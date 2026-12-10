---
title: "Credits and license"
description: "Where abay's design and SQL come from, and its license."
---

abay's design and SQL are derived from [pg-boss](https://github.com/timgit/pg-boss) by Tim Jones, MIT license, studied at version 12.41.0. "Derived" means that abay's schema (tables, indexes, the job state enum) began as a copy of pg-boss's schema version 48, and that abay's SQL statements are ported from pg-boss statement for statement, keeping the fixes for races and deadlocks they carry. The Go code, the API, and the additions (the SQL send and publish functions, the one-statement publish, interval schedules, `Leader`, the wake-ups) are abay's own. abay does not interoperate with pg-boss. The pg-boss license notice is in [`NOTICE`](https://github.com/dagimg-dot/abay/blob/main/NOTICE).

## License

abay is released under the MIT license. See [`LICENSE`](https://github.com/dagimg-dot/abay/blob/main/LICENSE). The pg-boss notice for the derived schema and SQL is in [`NOTICE`](https://github.com/dagimg-dot/abay/blob/main/NOTICE).
