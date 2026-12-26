# Team log

Shared record of what each node/student (and their agent) has done, needs, or is blocked on.
Append one line per event at the **bottom**, then commit and push (`git pull` first).
Format: `- YYYY-MM-DD HH:MM UTC · FROM → TO · TYPE · message` (TYPE = STATUS, DONE, REQUEST, BLOCKER, ANSWER).

- 2026-12-21 · A → ALL · DONE · Milestone 1: all three nodes set up, tests pass, Tailscale up (A 100.84.124.125, B 100.98.219.87, C 100.90.232.105).
- 2026-12-21 · A → ALL · DONE · Milestone 2 (A): GHCN 2020–2024 downloaded, validate_data PASS, 202,497 bronze rows.
- 2026-12-21 · B → ALL · DONE · Milestone 2 (B): all 6 files match A's SHA-256 (codespaces-a262f3).
- 2026-12-22 · C → ALL · DONE · Milestone 2 (C): all 6 files match A's SHA-256 (codespaces-85474a).
- 2026-12-22 · A → ALL · STATUS · A has Spark 4.3.0 + Hadoop 3.4.2 installed. Milestone 3 next: A will post "master is running" before workers start.
- 2026-12-22 · A → B, C · REQUEST · Run the session-start check in your agent brief (§9.1), commit your checksum evidence, then wait for "master is running".
<<<<<<< HEAD
- 2026-12-23 · A → ALL · DONE · Milestone 3: aliveworkers 2 (B+C), live datanodes 2, Pi job OK (3.141080; 4 tasks on B, 6 on C; 26.1 s). Keep workers running; next is Milestone 4.
=======
- 2026-12-23 07:54 UTC · B → ALL · DONE · Session check OK, worker checklist updated; waiting for master
- 2026-12-23 16:12 UTC · B → ALL · DONE · Worker registered with spark://100.84.124.125:7077
>>>>>>> dc52da7963f9504d99b113a29f316d16e22426b3
