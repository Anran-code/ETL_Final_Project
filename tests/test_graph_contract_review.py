import unittest
from unittest.mock import patch
from contracts.queries import QUERIES as PUBLIC, validate_params
from graph.adapter import _validate, execute
from graph.queries import QUERIES


class Client:
    def __init__(self): self.clock=0
    def run(self,sql,params=None):
        if 'RETURN s.status' in sql: return [{'status':'ready'}]
        if 'excluded_movies_without_reviews' in sql:
            self.clock+=10
            return [{'excluded_movies_without_reviews':0}]
        self.clock+=1
        return [{'actor_a':'a','actor_b':str(i),'movie_count':2} for i in range(min(5,params['row_limit']))]


class ReviewTests(unittest.TestCase):
    def test_columns_follow_public_catalog(self):
        for q,spec in PUBLIC.items(): self.assertEqual(list(QUERIES[q].columns),spec['columns'],q)

    def test_public_parameters(self):
        cases=[('Q01',{}),('Q02',{}),('Q03',{}),('Q04',{}),('Q05',{'title':''}),
               ('Q10',{'min_positive_count':1001}),('Q11',{})]
        for q,p in cases:
            self.assertEqual(_validate(q,p,'fixture',100)[1],validate_params(q,p,'fixture'))

    def test_top_k_is_not_interface_truncation(self):
        for top,limit,truncated in [(1,100,False),(2,2,False),(3,2,True)]:
            self.assertEqual(execute('Q11',{'top_k':top},'fixture',limit,Client())['truncated'],truncated)

    def test_coverage_is_included_in_timing(self):
        c=Client()
        with patch('graph.adapter.time.perf_counter',side_effect=lambda:c.clock):
            r=execute('Q09',{},'fixture',100,c)
        self.assertEqual(r['execution_ms'],11000)
