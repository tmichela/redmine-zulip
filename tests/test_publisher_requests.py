from datetime import datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import get_ident
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from redminelib import Redmine
from requests import Response

from redmine_zulip.redmine import Publisher, format_topic, format_topic_legacy


class PublisherRequestTests(unittest.TestCase):
    def setUp(self):
        conf = {
            'DATABASE': {'sql3_file': 'sqlite:///:memory:'},
            'ZULIP': {'bot': 'unused', 'stream': 'issues'},
            'REDMINE': {'url': 'https://redmine.invalid', 'token': '', 'rss_feed': ''},
        }
        self.client = Mock()
        self.client.get_stream_id.return_value = {'stream_id': 7}
        self.client.get_stream_topics.return_value = {'topics': []}
        self.client.send_message.return_value = {'result': 'success', 'id': 100}
        self.client.update_message.return_value = {'result': 'success'}
        with patch('redmine_zulip.redmine.toml.load', return_value=conf), \
                patch('redmine_zulip.redmine.zulip.Client', return_value=self.client), \
                patch('redmine_zulip.redmine.Redmine'):
            self.publisher = Publisher('unused.toml')
        self.addCleanup(self.publisher._db.engine.dispose)
        self.publisher._get_feed = Mock(return_value=[])

    def issue(self, task_id=1, status='New', subject='An issue'):
        return {
            'task_id': task_id, 'subject': subject, 'status_name': status,
            'status_id': 1, 'updated': datetime.now(), 'description': '',
            'url': f'https://redmine.invalid/issues/{task_id}',
            'author': 'An author', 'title': subject, 'journals': '[]',
        }

    def ticket(self, issue, **changes):
        fields = {
            'id': issue['task_id'], 'subject': issue['subject'],
            'status': SimpleNamespace(name=issue['status_name'], id=1),
            'description': '', 'journals': [], 'attachments': [],
        }
        fields.update(changes)
        return SimpleNamespace(**fields)

    def assert_one_lookup(self):
        self.client.get_stream_id.assert_called_once_with('issues')
        self.client.get_stream_topics.assert_called_once_with(7)

    def test_many_issues_are_processed_on_calling_thread_with_one_lookup(self):
        issues = [self.issue(n) for n in range(1, 21)]
        for issue in issues:
            self.publisher.issues.insert(issue)
        requests = []

        def get_ticket(task_id):
            requests.append((task_id, get_ident()))
            return self.ticket(issues[task_id - 1])

        self.publisher.redmine.issue.get.side_effect = get_ticket
        self.publisher.run()

        self.assertEqual(requests, [(i['task_id'], get_ident()) for i in issues])
        self.assert_one_lookup()

    def test_poll_and_track_share_cache_and_resolve_new_closed_issue(self):
        issue = self.issue(status='Closed')
        entry = SimpleNamespace(
            id_=issue['url'], authors=[SimpleNamespace(name=issue['author'])],
            title=SimpleNamespace(value=issue['title']),
        )
        self.publisher._get_feed.return_value = [entry]
        self.publisher.redmine.issue.get.return_value = self.ticket(issue)
        self.publisher.run()

        topic, resolved = format_topic(issue)
        self.assertEqual(self.client.send_message.call_args.args[0]['topic'], topic)
        self.assertEqual(self.client.update_message.call_args.args[0]['topic'], resolved)
        self.assertEqual(self.publisher.zulip_topics(), [{'name': resolved, 'max_id': 100}])
        self.assert_one_lookup()

    def test_attachment_download_finishes_before_next_issues_lazy_journal_request(self):
        # Exercise the real client's temporary raw-response engine during downloads.
        self.publisher.redmine = Redmine('https://redmine.invalid', version='5.0.0')
        normal_engine = self.publisher.redmine.engine
        for task_id in (1, 2):
            self.publisher.issues.insert(self.issue(task_id))
        download_url = 'https://redmine.invalid/attachments/download/10/picture.png'
        requests_seen = []

        def request(method, url, **kwargs):
            include = kwargs['params'].get('include', '')
            raw = self.publisher.redmine.engine.return_raw_response
            requests_seen.append((url, include, raw, get_ident()))
            response = Response()
            response.status_code = 200
            response._content_consumed = True
            if url == download_url:
                response._content = b'image bytes'
                return response
            task_id = int(Path(url).stem)
            issue = {
                'id': task_id, 'subject': 'An issue', 'description': '',
                'status': {'id': 1, 'name': 'New'}, 'attachments': [],
            }
            if task_id == 1:
                issue['attachments'] = [{
                    'id': 10, 'filename': 'picture.png', 'content_type': 'image/png',
                    'author': {'id': 1, 'name': 'An author'}, 'content_url': download_url,
                }]
            # Omit journals initially to force the same lazy refresh as the traceback.
            if 'journals' in include:
                issue['journals'] = [] if task_id == 1 else [{
                    'id': 22, 'notes': 'An update', 'user': {'id': 1, 'name': 'An author'},
                }]
            response._content = json.dumps({'issue': issue}).encode()
            return response

        with TemporaryDirectory() as directory:
            def upload(attachment):
                path = self.publisher.redmine.download(download_url, savepath=directory)
                self.assertEqual(Path(path).read_bytes(), b'image bytes')
                self.assertIs(self.publisher.redmine.engine, normal_engine)
                return {'uri': '/user_uploads/picture.png'}

            with patch('requests.Session.request', side_effect=request), \
                    patch.object(self.publisher, 'upload_attachment', side_effect=upload):
                self.publisher.run()

        download_index = next(i for i, r in enumerate(requests_seen) if r[0] == download_url)
        journal_index = next(i for i, r in enumerate(requests_seen)
                             if r[0].endswith('/issues/2.json') and 'journals' in r[1])
        self.assertLess(download_index, journal_index)
        for url, include, raw, thread in requests_seen:
            self.assertEqual(raw, url == download_url)
            self.assertEqual(thread, get_ident())
        self.assertIs(self.publisher.redmine.engine, normal_engine)
        self.assertEqual(self.publisher.issues.find_one(task_id=2)['journals'], '[22]')
        self.assertEqual(self.client.send_message.call_count, 2)
        self.assert_one_lookup()

    def test_run_refreshes_metadata_even_on_same_publisher(self):
        issue = self.issue()
        self.publisher.issues.insert(issue)
        self.publisher.redmine.issue.get.return_value = self.ticket(issue)
        topics = [[{'name': 'First', 'max_id': 1}], [{'name': 'Second', 'max_id': 2}]]
        self.client.get_stream_id.side_effect = [{'stream_id': 7}, {'stream_id': 8}]
        self.client.get_stream_topics.side_effect = [{'topics': t} for t in topics]

        for expected in topics:
            self.publisher.run()
            self.assertEqual(self.publisher.zulip_topics(), expected)

        self.assertEqual(self.client.get_stream_id.call_count, 2)
        self.assertEqual(self.client.get_stream_topics.call_args_list, [call(7), call(8)])

    def test_legacy_subject_and_resolution_renames_share_updated_cache(self):
        issue = self.issue()
        legacy = format_topic_legacy(issue)[0]
        self.client.get_stream_topics.return_value = {'topics': [{'name': legacy, 'max_id': 10}]}
        self.publisher.issues.insert(issue)
        self.publisher.redmine.issue.get.return_value = self.ticket(
            issue, subject='Changed subject', status=SimpleNamespace(name='Closed', id=2),
        )
        self.publisher.run()

        topic, resolved = format_topic(issue)
        changed, changed_resolved = format_topic(dict(issue, subject='Changed subject'))
        self.assertEqual(
            [c.args[0]['topic'] for c in self.client.update_message.call_args_list],
            [topic, changed, changed_resolved],
        )
        self.assertEqual(self.publisher.zulip_topic_names(), [changed_resolved])
        self.assert_one_lookup()

    def test_successful_send_updates_latest_id_and_rename_merges_topics(self):
        issue = self.issue()
        topic = format_topic(issue)[0]
        self.client.get_stream_topics.return_value = {'topics': [
            {'name': topic, 'max_id': 10}, {'name': 'Destination', 'max_id': 200},
        ]}
        self.publisher.send(issue, 'Update')
        self.publisher._rename_topic(topic, 'Destination')

        self.assertEqual(self.client.update_message.call_args.args[0]['message_id'], 100)
        self.assertEqual(self.publisher.zulip_topics(), [{'name': 'Destination', 'max_id': 200}])
        self.assert_one_lookup()

    def test_closed_issue_matches_reported_topic_despite_older_truncation(self):
        issue = self.issue(
            246322, status='Closed',
            subject='Gui slow when accessing to the device HED_EXAMPLE with a longer name',
        )
        name = 'Gui slow when accessing to the device HED_EX... - #246322'
        self.assertNotEqual(name, format_topic(issue)[0])
        self.client.get_stream_topics.return_value = {'topics': [{'name': name, 'max_id': 648518103}]}
        self.publisher.issues.insert(issue)
        self.publisher.redmine.issue.get.return_value = self.ticket(issue)

        self.publisher.run()

        self.client.update_message.assert_called_once()
        self.assertEqual(self.client.update_message.call_args.args[0]['message_id'], 648518103)
        self.assertEqual(self.client.update_message.call_args.args[0]['topic'], format_topic(issue)[1])
        self.assert_one_lookup()

    def test_resolving_similar_titles_uses_complete_issue_id(self):
        issue = self.issue(246322, status='Closed')
        neighbor = self.issue(246321)
        topic, resolved = format_topic(issue)
        neighbor_topic = format_topic(neighbor)[0]
        self.client.get_stream_topics.return_value = {'topics': [
            {'name': neighbor_topic, 'max_id': 1}, {'name': topic, 'max_id': 2},
        ]}

        self.publisher.topic_resolution(issue)

        self.assertEqual(self.client.update_message.call_args.args[0]['message_id'], 2)
        self.assertEqual(self.publisher.zulip_topics(), [
            {'name': neighbor_topic, 'max_id': 1}, {'name': resolved, 'max_id': 2},
        ])
        self.assert_one_lookup()

    def test_reopening_issue_matches_topic_by_id_after_subject_change(self):
        issue = self.issue(246322)
        self.client.get_stream_topics.return_value = {'topics': [
            {'name': '✔ Older truncated subject... - #246322', 'max_id': 2},
        ]}

        self.publisher.topic_resolution(issue)

        self.assertEqual(self.client.update_message.call_args.args[0]['topic'], format_topic(issue)[0])
        self.assert_one_lookup()

    def test_retiring_closed_issue_resolves_topic_before_deleting_row(self):
        issue = self.issue(status='Closed')
        issue['updated'] = datetime.now() - timedelta(days=30)
        topic, resolved = format_topic(issue)
        self.client.get_stream_topics.return_value = {'topics': [{'name': topic, 'max_id': 2}]}
        self.publisher.issues.insert(issue)
        self.publisher.redmine.issue.get.return_value = self.ticket(issue)

        def rename(request):
            self.assertIsNotNone(self.publisher.issues.find_one(task_id=issue['task_id']))
            return {'result': 'success'}

        self.client.update_message.side_effect = rename
        self.publisher.run()

        self.client.update_message.assert_called_once()
        self.assertEqual(self.client.update_message.call_args.args[0]['topic'], resolved)
        self.assertIsNone(self.publisher.issues.find_one(task_id=issue['task_id']))
        self.assert_one_lookup()

    def test_failed_resolution_keeps_closed_issue_for_retry(self):
        issue = self.issue(status='Closed')
        issue['updated'] = datetime.now() - timedelta(days=30)
        topic = format_topic(issue)[0]
        self.client.get_stream_topics.return_value = {'topics': [{'name': topic, 'max_id': 2}]}
        self.publisher.issues.insert(issue)
        self.publisher.redmine.issue.get.return_value = self.ticket(issue)
        self.client.update_message.return_value = {'result': 'error', 'msg': 'Temporary failure'}

        self.publisher.run()

        self.client.update_message.assert_called_once()
        self.assertIsNotNone(self.publisher.issues.find_one(task_id=issue['task_id']))
        self.assertEqual(self.publisher.zulip_topic_names(), [topic])
        self.assert_one_lookup()

        self.client.update_message.return_value = {'result': 'success'}
        self.publisher.run()
        self.assertEqual(self.client.update_message.call_count, 2)
        self.assertIsNone(self.publisher.issues.find_one(task_id=issue['task_id']))
        self.assertEqual(self.publisher.zulip_topic_names(), [format_topic(issue)[1]])

    def test_failed_legacy_rename_keeps_closed_issue_for_retry(self):
        issue = self.issue(status='Closed')
        issue['updated'] = datetime.now() - timedelta(days=30)
        legacy = format_topic_legacy(issue)[0]
        self.client.get_stream_topics.return_value = {'topics': [{'name': legacy, 'max_id': 2}]}
        self.publisher.issues.insert(issue)
        self.publisher.redmine.issue.get.return_value = self.ticket(issue)
        self.client.update_message.return_value = {'result': 'error', 'msg': 'Temporary failure'}

        self.publisher.run()

        self.client.update_message.assert_called_once()
        self.assertIsNotNone(self.publisher.issues.find_one(task_id=issue['task_id']))
        self.assertEqual(self.publisher.zulip_topic_names(), [legacy])
        self.assert_one_lookup()

    def test_send_uses_existing_resolved_topic_with_older_truncation(self):
        issue = self.issue(246322, status='Closed')
        name = '✔ Older truncated subject... - #246322'
        self.client.get_stream_topics.return_value = {'topics': [{'name': name, 'max_id': 2}]}

        self.publisher.send(issue, 'Update')

        self.assertEqual(self.client.send_message.call_args.args[0]['topic'], name)
        self.assertEqual(self.publisher.zulip_topics(), [{'name': name, 'max_id': 100}])
        self.assert_one_lookup()

    def test_subject_change_on_existing_resolved_topic(self):
        issue = self.issue(246322, status='Closed')
        topic = format_topic(issue)[1]
        self.client.get_stream_topics.return_value = {'topics': [{'name': topic, 'max_id': 2}]}
        self.publisher.issues.insert(issue)
        self.publisher.redmine.issue.get.return_value = self.ticket(issue, subject='Updated subject')

        self.publisher.run()

        self.assertEqual(
            self.client.update_message.call_args.args[0]['topic'],
            format_topic(dict(issue, subject='Updated subject'))[1],
        )
        self.assert_one_lookup()

    def test_failed_writes_do_not_change_cached_topics(self):
        issue = self.issue()
        topic = format_topic(issue)[0]
        original = [{'name': topic, 'max_id': 10}]
        self.client.get_stream_topics.return_value = {'topics': original}
        self.client.send_message.return_value = {'result': 'error', 'code': 'BAD_REQUEST'}
        self.client.update_message.return_value = {'result': 'error'}
        self.publisher.send(issue, 'Update')
        self.publisher._rename_topic(topic, 'Destination')

        self.assertEqual(self.publisher.zulip_topics(), original)
        self.assert_one_lookup()

    def test_rate_limit_retry_returns_id_and_updates_cache_without_refetch(self):
        self.client.send_message.side_effect = [
            {'result': 'error', 'code': 'RATE_LIMIT_HIT', 'retry-after': 1},
            {'result': 'success', 'id': 101},
        ]
        issue = self.issue()
        with patch('redmine_zulip.redmine.sleep') as sleep:
            self.assertEqual(self.publisher.send(issue, 'Update'), 101)
        sleep.assert_called_once_with(1.1)
        self.assertEqual(self.publisher.zulip_topics(), [{'name': format_topic(issue)[0], 'max_id': 101}])
        self.assert_one_lookup()


if __name__ == '__main__':
    unittest.main()
