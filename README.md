# Redmine-Zulip publisher

Simple Zulip client application for Redmine integration. This client application gets
issues from an RSS feed, publish new issues and update existing issues on Zulip.

Each issue go in a separate topic in the configured stream, making it easy to discuss
and collaborate on issues/tasks. new replies and attachments for an issue will be
published in the topic.

Example: ![](doc/_static/zulip-redmine.png)

# Installation

to install the package:

```bash
$ git clone https://github.com/tmichela/redmine-zulip.git
$ python3 -m pip install ./redmine-zulip
```

# Usage


```python
from redmine_zulip import Publisher
publisher = Publisher('~/configuration.toml')
# check rss url for new issues and update existing issues
publisher.run()
```

or from the command line:

```console
redmine-zulip-publisher ~/config.toml
```

Requests are sent sequentially. The configured channel ID and its topic list are
looked up at most once per run and cached for both polling and tracking. Successful
message sends and topic renames update the local cache. Calling `run()` again
refreshes the cache for the next run.

# Configuration

```toml
[DATABASE]
# sqlite3 database file
sql3_file = 'sqlite:///redmine-publisher.db'

[LOGGING]
file = 'something.log'
level = 'INFO'
rotation = 'monthly'
retention = '6 months'

[REDMINE]
# redmine url
url = 'https://in.xfel.eu/redmine'
# redmine access token
token = ''
# redmine rss access key (used to populate key= in rss_feed)
rss_key = ''
# redmine rss feed for new tasks
rss_feed = ''

[ZULIP]
# zulip stream to publish tickets
stream = 'da-tickets'
# configuration file for the zulip bot: publish new messages
bot = ''

[OPTIONS]
# enable reminder bot on inactive open tickets, disabled by default
remind_open = 14  # Days
# stop tracking closed tasks #days after it's been closed, default 7
discard_closed = 7  # Days
# grace window before removing tickets that temporarily 404, default 3
missing_grace_days = 3  # Days
```
