import json
import tempfile
import unittest
from pathlib import Path
from graph.adapter import execute
from graph.exporter import export_query
from graph.browser import list_page


class Client:
    def __init__(self): self.calls=[]
    def run(self, sql, params=None):
        self.calls.append((sql,params))
        if 'RETURN s.status' in sql: return [{'status':'ready'}]
        if 'excluded_insufficient_date_precision' in sql:
            return [{'excluded_insufficient_date_precision':3}]
        data=[{'movie_id':str(i),'title':'Movie '+str(i)} for i in range(5)]
        offset=params.get('offset',0)
        return data[offset:offset+params.get('row_limit',10)]


class DeliveryTests(unittest.TestCase):
    def test_coverage_returned(self):
        self.assertEqual(execute('Q02',{'year':2001},'s',client=Client())['coverage'],
                         {'excluded_insufficient_date_precision':3})

    def test_list_pages_have_no_overlap(self):
        c=Client()
        a=list_page(c,'s','movies',1,2); b=list_page(c,'s','movies',2,2)
        self.assertEqual([r['movie_id'] for r in a['rows']],['0','1'])
        self.assertEqual([r['movie_id'] for r in b['rows']],['2','3'])
        self.assertTrue(b['has_next'])
        self.assertFalse(list_page(c,'s','movies',3,2)['has_next'])
        with self.assertRaises(ValueError): list_page(c,'s','movies',0)

    def test_export_all_rows_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest=Path(tmp)/'rows.jsonl'
            receipt=export_query(Client(),'Q05',{'title':'Movie'},'s',dest,page_size=2)
            self.assertEqual(receipt['row_count'],5)
            self.assertEqual(receipt['status'],'complete')
            self.assertEqual(len(dest.read_text().splitlines()),5)
            with self.assertRaises(FileExistsError): export_query(Client(),'Q05',{'title':'Movie'},'s',dest)

    def test_top_k_preserved_unless_explicit(self):
        with tempfile.TemporaryDirectory() as tmp:
            for all_combinations, expected in [(False,2),(True,5)]:
                r=export_query(Client(),'Q11',{'top_k':2},'s',Path(tmp)/str(expected),
                               page_size=2,all_combinations=all_combinations)
                self.assertEqual(r['row_count'],expected)

    def test_failure_never_publishes_complete_output(self):
        class Failing(Client):
            def run(self,sql,params=None):
                if params and params.get('offset',0)>0: raise RuntimeError('lost connection')
                return super().run(sql,params)
        with tempfile.TemporaryDirectory() as tmp:
            dest=Path(tmp)/'rows.jsonl'
            with self.assertRaises(RuntimeError):
                export_query(Failing(),'Q05',{'title':'Movie'},'s',dest,page_size=2)
            self.assertFalse(dest.exists())
            self.assertEqual(json.loads(Path(str(dest)+'.manifest.json').read_text())['status'],'failed')
