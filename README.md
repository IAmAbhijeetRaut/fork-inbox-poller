# fork-inbox-poller

A tiny helper that checks my Notion "Fork Inbox" list every ten minutes and sends new links to my private fork pipeline.
It contains no secrets (keys are stored as encrypted repository secrets) and uses no AI.

- `poll.js` reads queued rows from Notion and files a request in the private pipeline.
- `.github/workflows/poll.yml` runs it on a schedule (this repo is public so the scheduled runs are free).
