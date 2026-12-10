import unittest
import io
import json
from contextlib import redirect_stdout
from unittest.mock import patch

from graph.__main__ import main, parse_params


class CommandLineTests(unittest.TestCase):
    def test_native_shell_friendly_key_value_parameters(self):
        self.assertEqual(parse_params('{}', ['min_movies=2', 'genre_id=action']),
                         {'min_movies': 2, 'genre_id': 'action'})

    def test_query_error_returns_nonzero_exit_code_and_json(self):
        failure = {'status': 'error', 'error': {'code': 'SNAPSHOT_NOT_FOUND'}}
        output = io.StringIO()
        with patch('sys.argv', ['graph', 'query', 'Q13', 'missing']), \
             patch('graph.__main__.execute', return_value=failure), \
             redirect_stdout(output):
            with self.assertRaises(SystemExit) as raised:
                main()
        self.assertNotEqual(raised.exception.code, 0)
        self.assertEqual(json.loads(output.getvalue()), failure)
