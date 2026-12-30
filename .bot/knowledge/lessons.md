# Lessons

<!-- distilled-through: 2026-12-30 -->

## Scala client [lang=scala]
- L-0006 (1×, #962): Never place a retry/backoff sleep inside a synchronized method or block: the thread holds the object monitor for the whole sleep (up to the max retry duration) and starves every other caller.
- L-0007 (1×, #866): When exposing a profile field as a Spark option, name the option key to match the profile JSON deserializer's field name, or the supplied value is silently dropped.
- L-0036 (1×, #1100): When raising an error about a delta-sharing encoded path, exclude the table-path and segment contents and drop any exception cause that quotes them, since the table path can embed the profile file location.

## Scala tests [phase=cover; lang=scala]
- L-0008 (1×, #836 #837): Reserve the integrationTest tag for tests that genuinely need cloud credentials or real tables; the tag makes external contributors skip the test in pre-commit.
- L-0013 (1×, #1043): Assert on parsed JSON nodes, not exact substrings; JSON field order is insignificant and varies across server implementations.
- L-0014 (1×, #1044): Read endpoint and bearer token from the test run's profile rather than hardcoding them; some servers mint fresh recipient credentials per run.
- L-0015 (1×, #1044): In cross-implementation integration tests assert on stable signals (HTTP status, error presence), not an exact errorCode string or message text, which differ per server.
- L-0017 (1×, #1045): Compare list-endpoint responses (shares, tables) by sorting both sides on a stable key; the protocol leaves element order unspecified and it varies per server.
- L-0018 (1×, #1040): Define the integration-test share/table catalog once in a shared data file consumed by every server under test, rather than duplicating the fixture definitions in each server's code.
- L-0030 (1×, #1084): To assert which capability an endpoint advertises, exercise that endpoint's real public API method and capture the outgoing request, rather than calling the header-construction helper directly on a hand-built URL.

## Python connector [lang=python]
- L-0009 (1×, #1030): Under pandas 3, pd.Timestamp columns default to microsecond resolution (pandas 2 used nanosecond); normalize timestamp dtype in tests instead of asserting nanosecond.
- L-0016 (1×, #1045): Assert a mid-stream streaming (CDF) failure by its exception type plus the server's stream-failure marker in the unparseable payload, and assert up-front rejections as HTTP errors; one broad message regex also matches unrelated pre-stream errors.
- L-0020 (1×, #1035): For a streamed response that can fail after HTTP 200, opt in to a trailing end-of-stream action, surface its error and status as a typed exception, retry only on 429/5xx, and treat a promised-but-missing trailing action as a truncated, retryable response.
- L-0021 (1×, #1035): Scope a capability only some endpoints honor to a per-request header merged over the session value, never to session-global headers, so it neither leaks to other endpoints nor drops the session's auth headers.
- L-0031 (2×, #1096 #1047): When auto-resolving the query format for a range or CDF query, pin the metadata probe to the end of the range (ending version, then ending timestamp, else latest) so the chosen format matches the snapshot there; the server's format can differ across the range.
- L-0032 (2×, #1096 #1047): When routing a CDF query to the delta kernel path, default include_historical_metadata to True (unless the caller set it explicitly) so the kernel can replay the delta log's metadata changes across the range.
- L-0033 (2×, #1096 #1047): When adding format or read-path auto-resolution, keep queries the proven path already serves on that path wherever the newer path has known gaps (e.g. CDF ranges with schema changes), so queries that work today do not silently change behavior.

## Build
- L-0010 [lang=python] (1×, #913): Generate committed public lockfiles against public indexes so no internal-only mirror URLs leak in or break external dependency resolution.
- L-0011 [lang=scala] (1×, #883): Remove resolver/repository URLs for shut-down services (e.g. dl.bintray.com) from build config: an abandoned dependency domain can be re-registered to serve malicious artifacts.

## CI / bot
- L-0012 (1×, #1048): Before executing agent- or issue-authored code, unset every sensitive token (model, git/GitHub, and cloud) or sandbox it credential-less; scrubbing only cloud credentials still allows token exfiltration via prompt injection.
- L-0019 (1×, #1064): When renaming a bot identity used in self-reply guards or allow/deny login sets, accept both the old and new logins during the migration window; drop the old one only after the App/secrets cutover is confirmed, or old-bot comments stop being filtered and can trigger bot loops.
- L-0023 (1×, #1067): Set every bot self-reply guard and login allowlist to the exact login the App actually posts under, verified against a real posted comment (not the App display name or PR text); a one-token divergence like review vs reviewer silently defeats the guard and can re-trigger runs.
- L-0026 (1×, #1070): In a red/green bug-reproduction harness, treat setup/compile/collection failure as an error (never as 'red'); require real assertion failures with errors==0 for red, and require the exact testcases that failed pre-fix to pass post-fix, not any pass with nothing failed.
- L-0027 (1×, #1070): Grant contents:write to the App token used for GitHub's resolveReviewThread mutation (pull-requests:write alone is rejected), but confine that elevated token to the resolve call and keep it out of any LLM/agent step that reads untrusted PR or comment text.
- L-0028 (1×, #1070): When deriving bot control state (e.g. round caps) from the bot's own posted comments, anchor the parsing regex to a trusted trailing marker and match the author by exact App login, not Bot type, so untrusted embedded log output or a spoofed marker cannot manipulate counts.
- L-0034 [phase=review] (1×, #1047): Re-verify a PR against a trial merge of current main before merging when its green CI predates an interacting change, since a stale green run plus absent required status checks will not catch the conflict.

## Python tests [phase=cover; lang=python]
- L-0022 (1×, #1035): Assert against full literal expected strings and the actual outgoing request, never a value reconstructed by the production code path or read back from the same state the code copies from, since such assertions are tautologically true.
- L-0035 (1×, #1096): To prove a code path is not consulted, make its stub return the value that would produce the wrong result if consulted, so any accidental call flips the assertion.

## Integration tests [phase=cover]
- L-0024 (1×, #1072): Require (and validate) an absolute path for any env-var file location consumed by more than one test harness; forked sbt suites and pytest resolve relative paths against different working directories.

## Protocol
- L-0025 (1×, #1080): Make every delta-sharing capability-header key safe to ignore: servers and clients must drop unrecognized keys without failing, and any side that sets a capability must still work correctly when the peer silently ignored it.
- L-0029 (1×, #1085 #1084): Advertise the versionlesscdf capability only on queryTableChanges (change-data-feed) requests, never on queryTable, metadata, or list endpoints, since no other endpoint can return versionless CDF; suppress it for streaming.
