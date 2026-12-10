"""Optimization evidence must reject unverified reference files before querying."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from graph.optimization import main


class OptimizationEvidenceTests(unittest.TestCase):
    def test_tampered_answer_file_is_rejected_before_database_access(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cases, receipt, output = root/'cases.json', root/'receipt.json', root/'out.json'
            cases.write_text(json.dumps([{'query_id':'Q11','params':{},'rows':[]}]),encoding='utf-8')
            receipt.write_text(json.dumps({'answer_sha256':'0'*64,'snapshot_id':'fixture',
                'source_manifest_sha256':'a'*64}),encoding='utf-8')
            with patch('sys.argv',['optimization','--cases',str(cases),'--reference-receipt',str(receipt),
                    '--snapshot-id','fixture','--output',str(output)]):
                with self.assertRaisesRegex(ValueError,'reference'):
                    main()
            self.assertFalse(output.exists())
