import asyncio
import json
import multiprocessing
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from pydantic import ValidationError
from app import service, store
from app.main import storage_error_handler
from app.schemas import TaskCreate


def create_in_process(path, number):
    store.DATA_FILE = Path(path)
    service.create_task({'title': f'Task {number}', 'description': 'Launch product', 'priority': 'low'})


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name) / 'tasks.json'
        self.patch = patch.object(store, 'DATA_FILE', self.path)
        self.patch.start()

    def tearDown(self):
        self.patch.stop()
        self.directory.cleanup()

    def create(self, number=0):
        return service.create_task({'title': f'Task {number}', 'description': 'Launch product', 'priority': 'low'})

    def test_thread_concurrency(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            tasks = list(pool.map(self.create, range(40)))
        self.assertEqual(len({t['id'] for t in tasks}), 40)
        self.assertEqual(len(store.load_tasks()), 40)

    def test_process_concurrency(self):
        processes = [multiprocessing.Process(target=create_in_process, args=(str(self.path), n)) for n in range(6)]
        for process in processes: process.start()
        for process in processes:
            process.join(20)
            self.assertEqual(process.exitcode, 0)
        self.assertEqual(len(store.load_tasks()), 6)
        self.assertEqual(len({t['id'] for t in store.load_tasks()}), 6)

    def test_completion_persists_and_is_idempotent(self):
        task = self.create()
        completed = service.complete_task(task['id'])
        original = self.path.read_bytes()
        self.assertEqual(service.get_task(task['id']), completed)
        self.assertEqual(completed['status'], 'done')
        self.assertIsNotNone(completed['completed_at'])
        self.assertEqual(service.complete_task(task['id']), completed)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertIsNone(service.complete_task(999))

    def test_failed_replace_preserves_data_and_cleans_temp(self):
        self.create()
        original = self.path.read_bytes()
        with patch('app.store.os.replace', side_effect=OSError('disk error')):
            with self.assertRaises(store.StorageError): self.create(2)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(sorted(p.name for p in self.path.parent.iterdir()), ['tasks.json', 'tasks.lock'])

    def test_interrupted_write_preserves_original(self):
        self.create()
        original = self.path.read_bytes()
        def interrupted(tasks, handle, **kwargs):
            handle.write('[')
            raise OSError('Interrupted write')
        with patch('app.store.json.dump', side_effect=interrupted):
            with self.assertRaises(store.StorageError): self.create(2)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(len(list(self.path.parent.iterdir())), 2)

    def test_invalid_storage(self):
        valid = self.create()
        for content in ('{', '{}', '[{}]', '[null]', json.dumps([{**valid, 'status': 'invalid'}]), json.dumps([valid, valid]), json.dumps([{**valid, 'id': '1'}])):
            with self.subTest(content=content):
                self.path.write_text(content)
                with self.assertRaises(store.StorageError): store.load_tasks()
                with self.assertRaises(store.StorageError): self.create(2)
                self.assertEqual(self.path.read_text(), content)

    def test_missing_storage(self):
        self.assertEqual(store.load_tasks(), [])
        self.assertEqual(self.create()['id'], 1)

    def test_title_validation(self):
        for title in ('   ', '\t\n ', 'ab', 'x'*81):
            with self.subTest(title=title), self.assertRaises(ValidationError): TaskCreate(title=title)
        self.assertEqual(TaskCreate(title=' Task ').title, ' Task ')

    def test_search_and_status_regression(self):
        first = self.create(1)
        self.create(2)
        service.complete_task(first['id'])
        self.assertEqual(len(service.list_tasks()), 2)
        self.assertEqual(len(service.list_tasks(q='LaUnCh')), 2)
        self.assertEqual(len(service.list_tasks(q='ask 1')), 1)
        self.assertEqual(len(service.list_tasks(q='PRODUCT', status='open')), 1)
        self.assertEqual(len(service.list_tasks(q='task 1', status='open')), 0)
        self.assertEqual(len(service.list_tasks(status='done')), 1)
        self.assertEqual(service.list_tasks(q='missing'), [])

    def test_controlled_storage_error_response(self):
        response = asyncio.run(storage_error_handler(None, store.StorageError('private path')))
        self.assertEqual(response.status_code, 503)
        self.assertEqual(json.loads(response.body), {'detail': 'Task storage is unavailable.'})


if __name__ == '__main__':
    unittest.main()
