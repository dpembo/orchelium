# Orchelium codebase review

Review date: 15 November 2026. This replaces the 12 November review. Scope is the hub, the agent under `agent/src`, shared crypto, views, tests, and the Docker image. No application code was changed for this review.

The bar is a **single-operator home lab**: one hub on the LAN, a handful of agents, HTTP on a trusted network, and a small set of invited users. Findings are scored for that use. Where a commercial product (internet-facing, more than one tenant, a security review, or a support contract) would treat the same code differently, that is called out on the finding.

## What changed since 12 November

The hub is no longer one 5,400-line route file. Routes live under `routes/`, and the startup path waits for the database, the encryption key, and agent credentials before `listen`. The issues that dominated the last review are fixed in code, and several have tests:

| Previous issue | Current state |
|---|---|
| `POST /saveScript` had no authentication | Session, script permission, and CSRF are required (`routes/scripts.js`) |
| MQTT password embedded in Agent Status for every viewer | Install command is built server-side and returned only to `agents.create` (`routes/agents.js`, `utils/agentInstallCommand.js`) |
| One default key used as the session secret and the data key | New installs get a random key in `data/encryption-key` (mode `0600`). The session secret is a separate file. Legacy installs that already have ciphertext keep `CHANGEIT` until Settings rotates it |
| New ciphertext used AES-CBC with no MAC | New values use AES-GCM (`passman.js`). Old CBC values still decrypt |
| Open redirects on login and job actions | `utils/safeRedirect.js` rejects absolute and protocol-relative URLs |
| Viewers could run or delete jobs with GET | Run and delete are POST, CSRF-checked, and require `jobs.edit` / `jobs.delete` |
| Job scripts could read files outside `scripts/` | `resolveScriptPath` refuses `..` and absolute paths |
| Approved agents with no token could be impersonated | A WebSocket or message without a valid token is rejected (`communications/agentAuth.js`) |
| Session stored the password hash and was not regenerated | Login stores the username, regenerates the session, and reloads a public user. The cookie still has no `maxAge` (finding 2) |
| Viewers could start orchestrations | Execute requires `orchestrations.execute`, which the viewer preset does not have. Agent metric queries still require only `agents.view` (finding 4) |
| Backup and plugin zips extracted without a path jail | Both walk entries, reject links, and require the destination to stay inside the target directory. Tests cover the backup case |
| Credential writes were fire-and-forget | Writes are chained, and a failed write rolls the memory map back |

That is a real change in the threat model for a home lab. The remaining items are smaller, or they are acceptable on a LAN and would not be acceptable on the public internet.

## How to read severity

**Homelab** is the severity used in the table. **Commercial** is what a product review would say if this were sold as a multi-user service on the internet. They match unless the finding says otherwise.

---

## Findings

### 1. Webhook keys are still plaintext, and the URL is still a valid place to put them

| | |
|---|---|
| Homelab severity | Medium |
| Commercial severity | High |
| Category | Security |
| Location | `webhooksData.js` — `validateWebhookKey`; `webhookManager.js` — `extractWebhookKeyFromRequest`; `routes/webhooks.js` — `POST /api/webhook/trigger/:jobName` |

**Problem.** Keys are stored in LevelDB and compared with `===`. `webhookManager.js` already has `hashWebhookKey` and `verifyWebhookKey`, and nothing calls them. `createWebhook` still saves the raw key. The trigger route still accepts `?key=`, and the error text tells the caller to use that query parameter. On a home hub that is not published to the internet, the key mostly lives in your own proxy log. On an internet-facing hub, that log line is the credential, there is no rate limit, and a backup of the database contains every live key.

**Recommendation.** Store the hash with the helpers that already exist, compare with `verifyWebhookKey`, and accept the key only from `X-Webhook-Key`. A limiter is worth adding if the hub is reachable beyond the LAN.

**Benefit.** A copied access log or a backup file no longer starts jobs.

**Estimated effort.** Medium

**Commercial difference.** A commercial review would block a release on query-string secrets and on unsalted equality. For a home lab, header-only plus a hash is enough; a full gateway and per-tenant quota is not.

---

### 2. Browser sessions do not expire

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Security |
| Location | `routes/auth.js` — `POST /login.html`; `models/user.js` — `toPublicUser`, `bindSessionUser`, `isAuthenticated`; session setup in `server.js` |

**Problem.** Login stores the username, calls `req.session.regenerate`, and logs `req.ip`. Each authenticated request reloads a public user that omits the password hash and any reset or invite token. That object is non-enumerable, so the session store does not save it. `X-Forwarded-For` is trusted only when `ORCHELIUM_TRUST_PROXY=true`. `secure` is on only when `NODE_ENV=production`, which is the right default for plain HTTP on the LAN.

The cookie has no `maxAge`. MemoryStore drops every session when the process restarts. Until then, the browser keeps the cookie until it is closed. There is no idle timeout.

**Recommendation.** Set a `maxAge` that matches how long a LAN login should last. Leave `secure: false` for plain HTTP. Do not put the user record back into the session. Set `NODE_ENV=production` and `ORCHELIUM_TRUST_PROXY=true` only when TLS terminates in front of the hub.

**Benefit.** A laptop left signed in does not stay signed in until the hub restarts.

**Estimated effort.** Small

**Commercial difference.** Idle timeout and `Secure` cookies would still be release blockers. Forcing `Secure` on the current Docker image would lock out `http://192.168.x.x:8082`, which is how this product is actually installed. Do not flip that default without a TLS story.

---

### 3. The agent HTTP port is an unauthenticated control port

| | |
|---|---|
| Homelab severity | Medium |
| Commercial severity | High |
| Category | Security |
| Location | `agent/src/http.js`; `agent/src/liveness.js` — `livenessProbe`; `agent/src/runtime.js` — `PORT: 49991` |

**Problem.** The agent listens on all interfaces. `POST /api/server-restart` has no credential and resets reconnect backoff. `GET /` runs `livenessProbe`, which publishes an MQTT test message, runs `df` via `execSync`, and returns the agent id, install path, broker address, and job counts. `GET /debug` with no token generates a debug token and writes it to the agent log; `GET /debug/on` turns debug on for anyone who can read that log.

On a home LAN the people who can open port 49991 are usually the same people who can SSH to the box. The probe is still a bad health check: every poll has a side effect on the broker, and a noisy poller blocks the agent on `df`.

**Recommendation.** Bind the agent HTTP server to `127.0.0.1` unless you have a reason not to. Require the connection token on `/api/server-restart` and `/debug`. Make `GET /` return `{ status }` without publishing or shelling out.

**Benefit.** A guest on the LAN cannot poke agents into reconnect loops or scrape broker addresses. Health checks stop touching MQTT.

**Estimated effort.** Medium

**Commercial difference.** An unauthenticated management port on `0.0.0.0` would fail a network review. A home lab can keep the port if it is bound to localhost and the hub reaches the agent over the existing WebSocket or MQTT channel.

---

### 4. A viewer can still query agent paths

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Security |
| Location | `routes/agents.js` — `POST /rest/agent/:id/metric`; `server.js` — `validateCsrf`; `models/user.js` — `ROLE_PRESETS.viewer` |

**Problem.** Starting an orchestration requires `orchestrations.execute`. The viewer preset and the default invite do not have it. Schema version 3 grants it only to accounts that can already create, edit, delete, or import orchestrations. Classic job run requires `jobs.edit`.

Querying an agent metric (`dir_size`, `file_age`, disk usage) still requires only `agents.view`, which the viewer has. The agent rejects some characters in the path and still runs `du` and `df`. CSRF is skipped for every `/rest` route, including execute. `SameSite=strict` blocks a foreign website from sending the cookie. It does not stop another page on this origin, or a future change that loosens the cookie.

A home lab with one admin will not notice. A home lab that invited a viewer so they can look at history will notice if that account can ask agents about paths.

**Recommendation.** Restrict metric queries to `agents.edit` or a dedicated permission, and keep the path check on the agent. Require the CSRF header on state-changing `/rest` calls the UI already has a token for. Do not add a second execute permission.

**Benefit.** A viewer can look at history and cannot ask an agent to measure an arbitrary path.

**Estimated effort.** Small for the metric permission. Medium if every state-changing `/rest` route grows a CSRF check.

**Commercial difference.** View versus execute is already split for orchestrations and classic jobs. A commercial API would still require CSRF on those routes, and would not treat "view agents" as permission to measure paths. A home lab can live with `SameSite=strict` once metrics are off the viewer role.

---

### 5. A few GETs still change state

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Security |
| Location | `routes/agents.js` — `GET /rest/agents/install-command`, `GET /rest/agent/:id/ping`; `routes/settings.js` — `GET /rest/mqtt/reconnect`; `routes/debug.js` — `GET /rest/debug/on` |

**Problem.** Opening the install-command URL creates and stores a new agent install token, and the JSON includes the MQTT password when MQTT is enabled. That response is limited to `agents.create` and marked `no-store`, which is the right audience. It is still a GET, so a prefetch, a replayed link, or a second click mints another unused token. Ping, MQTT reconnect, and debug level are also GET. `SameSite=strict` covers cross-site browsers.

**Recommendation.** Make these POST with the CSRF token. The install command can stay a JSON response for the Deploy dialog.

**Benefit.** Deploying an agent no longer creates a credential as a side effect of navigation.

**Estimated effort.** Small

**Commercial difference.** Commercial APIs do not mint credentials on GET. A home lab that only opens this from the Deploy button is fine until that button is copied into a status page that loads for every viewer.

---

### 6. The agent still builds a shell string for job arguments

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Security |
| Location | `agent/src/executor.js` — `sanitizeCommandParams`, `executeBackupCommand`; `scheduler.js` — `runJob` (around line 729) |

**Problem.** Newlines are now collapsed, and a denylist escapes `;`, `&`, `|`, backticks, `$`, parentheses, angle brackets, and quotes before `bash -c`. That closes the newline injection from the last review. A denylist is still the wrong tool: the next character that bash treats specially will not be on the list. `runJob` still does `commandParams += inData` when threshold data is present, so a null parameter becomes the string `"null"`.

Parameters come from people who are already allowed to run shell on the agent. This is defence in depth, not a new remote code execution bug.

**Recommendation.** `spawn('bash', [file, ...args])` and pass trigger data in the environment, which the executor already supports. Coerce a missing parameter to `''`.

**Benefit.** Arguments cannot change which program runs, and you can delete the denylist.

**Estimated effort.** Medium

**Commercial difference.** A commercial agent would treat shell concatenation as a defect even for trusted job authors, because one plugin parameter becomes an incident. A home lab can sequence this behind the items above.

---

### 7. Legacy installs can still boot on `CHANGEIT`

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Security |
| Location | `utils/encryptionKey.js` — `loadOrCreateEncryptionKey`; `passman.js` — `enforceEncryptionKeyPolicy`, unused `deriveKey` |

**Problem.** A new install with no existing ciphertext writes a random key. An install that already has encrypted SMTP, MQTT, or agent tokens, and no `data/encryption-key`, writes `CHANGEIT` so those values still decrypt. The hub warns and adds a notification. `ORCHELIUM_KEY_ENFORCE` defaults to `warn`, so the process stays up. `padStringTo256Bits` is still the key schedule: long random keys are hashed, the short default is padded. `deriveKey` in `passman.js` is unused and uses the salt `BackupHubSalt`.

`strict` is the wrong control for that leftover. It exits before listen, and the only rotation path is the Settings form, so an old volume cannot get off `CHANGEIT` while `strict` is set. Setting `ORCHELIUM_ENCRYPTION_KEY` to a new value does not re-encrypt what is already stored. After a rotation, or on a new install, the variable does nothing until someone puts `CHANGEIT` back.

The other key changes also shrank what a published default can do. The session cookie uses `data/session-secret`. A current agent with `AGENT_TOKEN` verifies commands with that token and rejects the hub key, and the hub will not accept an approved agent that has no token. First enrollment is accepted on the open WebSocket without checking the hub signature. What `CHANGEIT` still exposes is data at rest on a hub that has not rotated: SMTP, MQTT, and the encrypted copies of the agent tokens.

`agent/src/key.js` no longer treats a missing `ORCHELIUM_ENCRYPTION_KEY` as `CHANGEIT`, and it ignores `ORCHELIUM_KEY_ENFORCE`. A current agent verifies commands with `AGENT_TOKEN`. Set `ORCHELIUM_ENCRYPTION_KEY` only on an old agent that still verifies commands with the hub key. The distributed `agent/agent.js` is a generated bundle and still has the old switch until the next agent build.

**Recommendation.** Keep the migration and the `warn` default, including the commented Compose line. Do not document `strict` as the setting for new or already-rotated hubs. Delete `deriveKey`. Rebuild the agent bundle when you next ship an agent, so the distributed file picks up the source change.

**Benefit.** Old hubs can still open Settings and rotate. New hubs are not sharing a published key, and docs do not tell people to set a variable that either does nothing or locks them out of rotation.

**Estimated effort.** Small to delete the dead helper.

**Commercial difference.** A commercial upgrade would re-encrypt before listen, with a migration command, and would not exit into a UI the process can no longer serve. HKDF or a KMS, with a key id on each ciphertext, is a product requirement. The file-in-`data/` design is the right homelab shape.

---

### 8. `/rest/data` can still read or replace any database key

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Security |
| Location | `routes/data.js`; `server.js` — `validateSensitiveDataToken` |

**Problem.** The route is behind the session and a second token. The token is no longer printed at startup, which removes the last review's main leak. It is still a random value that lives only in memory, is compared with `!==`, and is accepted as `?dataToken=`. There is no key allow-list, so a caller who learns the token can read or overwrite `AGENT_CREDENTIALS`. Nothing in the UI shows the token, so today the route is mostly a trap for a later logging change.

**Recommendation.** Delete the route, or allow a fixed set of keys that excludes credentials, users, and webhooks. If you keep it, compare with `timingSafeEqual` and do not accept the query string.

**Benefit.** A future debug log cannot become a database admin token.

**Estimated effort.** Small

**Commercial difference.** Generic key-value admin APIs do not ship. A home lab can delete this without losing a feature the UI uses.

---

### 9. The hub accepts HTTP before jobs are loaded

| | |
|---|---|
| Homelab severity | Medium |
| Commercial severity | Medium |
| Category | Reliability |
| Location | `server.js` — `hubBootPromise`; `app.listen` callback (around line 1658) |

**Problem.** The database, encryption key, agents, and agent credentials are ready before `listen`. The definition store, user migration, `scheduler.init`, and orchestration init still run inside the listen callback. User migration already calls `process.exit(1)` if it fails. The outer catch logs any other error and leaves the process up, so the container looks healthy while jobs will not run. A request in that window can hit an empty schedule list.

**Recommendation.** Finish migration, `scheduler.init`, and orchestration init before `listen`. Exit if they fail, the way user migration already does. Add `GET /health` that returns 503 until that work finishes, and point a Docker `HEALTHCHECK` at it.

**Benefit.** A restart does not serve a UI that cannot run the job you just clicked.

**Estimated effort.** Medium

**Commercial difference.** Same requirement. A commercial deploy would also refuse traffic at the load balancer until the check is green. A home lab gains the same thing from a Docker healthcheck.

---

### 10. Orchestration HTTP nodes call whatever URL the graph contains

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | High |
| Category | Security |
| Location | `orchestrationEngine.js` — HTTP execute node |

**Problem.** A node does `axios` to a URL from the graph, after template substitution, including bearer tokens and basic auth stored on the node. Anyone who can edit an orchestration can make the hub call cloud metadata addresses, the router admin port, or another container. That is also the feature: a backup flow that notifies Home Assistant or a webhook.

**Recommendation.** For a home lab, document that editing an orchestration is an admin action and keep auth values out of execution logs. For anything internet-facing, deny link-local and metadata addresses unless the node sets an explicit allow-private flag.

**Benefit.** A viewer who later gains edit rights cannot silently pivot through the hub without that being an obvious graph change.

**Estimated effort.** Medium if you add the denylist. Small to document.

**Commercial difference.** Server-side request forgery from a workflow node is a standard commercial finding and usually ships with an allow-list. Blocking it outright would remove a useful home-lab integration. Do not block it by default.

---

### 11. Routes are split, and they still share one pile of globals

| | |
|---|---|
| Homelab severity | Medium |
| Commercial severity | High |
| Category | Architecture |
| Location | `server.js` (about 1,730 lines, including the `global.*` block around line 1478); every file in `routes/` |

**Problem.** `routes/auth.js`, `routes/jobs.js`, and the others are real modules, which is why the last review's "one file" finding is closed. They are not independent. `server.js` assigns `logger`, `serverConfig`, `scheduler`, `validateCsrf`, and dozens of helpers onto `global`, and the route files read those names with no `require`. `routes/jobs.js` is still about 1,170 lines and also owns history and the about page. `server.js` is not in strict mode. A typo creates a global. Tests that load a route must build that global environment first.

This is workable for one maintainer and one process. It is how bugs like "this route sees a stale `scheduler`" survive.

**Recommendation.** Pass a small context into `register(app, ctx)` with `logger`, `config`, `scheduler`, and the permission helpers. Leave the globals until each route file has been switched. Split history out of `routes/jobs.js` when you next touch it. Do not start a framework.

**Benefit.** A route test can construct `ctx` instead of booting the hub. New code stops adding globals.

**Estimated effort.** Large, and it can be done one route file at a time.

**Commercial difference.** A commercial codebase would not pass review with implicit globals. A home lab does not need dependency injection libraries. An explicit `ctx` argument is the whole change.

---

### 12. Startup and route order are still hard to test

| | |
|---|---|
| Homelab severity | Medium |
| Commercial severity | Medium |
| Category | Testing |
| Location | `jest.config.js`; `communications/wsServerTransport.js`; `server.js` listen path |

**Problem.** New tests cover the security helpers: safe redirect, script paths, session secret, encryption key, key rotation, backup zip paths, install-command shaping, and agent connection decisions. That is the right layer, and it is why the regressions from the last review have a chance of staying fixed. Coverage collection still skips `server.js`, `routes/**`, `models/user.js`, and `backupManager.js`. `forceExit: true` hides open handles. The WebSocket server still binds a port from `init` during boot, so an HTTP test cannot import the hub casually.

**Recommendation.** Export `createApp(ctx)` that does not listen, and add a few `supertest` cases: a viewer cannot execute an orchestration and cannot query an agent metric, install-command requires `agents.create`, webhook trigger ignores `?key=` once that is removed, `/saveScript` without a session returns 401. Include `routes/**` in coverage after `createApp` exists. Drop `forceExit` once listen is behind `start()`.

**Benefit.** The next permission mistake fails in CI instead of in a reread of the route files.

**Estimated effort.** Large

**Commercial difference.** Commercial teams would require those HTTP tests before calling the route split done. A home lab can add them as the route you are already editing, not as a separate project.

---

### 13. Dead dependencies and two licenses are still in the tree

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Maintainability |
| Location | `package.json`; `server.js` (`lusca`, `body-parser`, `DEFAULT_WEBSOCKER_SERVER_PORT`); `README.md` license |

**Problem.** `mongoose`, `passport`, `passport-local`, `passport-local-mongoose`, `jws`, `text-encoding-utf-8`, and `lusca` are unused. `lusca` is required and never called. `body-parser` is required but is not a direct dependency. `DEFAULT_WEBSOCKER_SERVER_PORT` is still the unused string `'49981"'`. `package.json` says MIT and `README.md` says Apache 2.0. ESLint in CI installs ESLint 8 on the runner instead of a devDependency in this repo.

None of this changes home-lab behaviour. It does make `npm audit` noisier and makes a new contributor guess which license and which database client are real.

**Recommendation.** Remove the unused packages. Use `express.json()` and `express.urlencoded()`. Delete the dead port constant. Pick one license. Add ESLint as a devDependency with `no-undef` so a missing global fails CI.

**Benefit.** The install gets smaller, and a typo in a route file fails the build.

**Estimated effort.** Medium

**Commercial difference.** Unused auth libraries in a production image are a supply-chain finding. For a home lab they are clutter. Either way, deleting them is the same small change.

---

### 14. Logging and a few request paths still do too much work

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Performance |
| Location | `server.js` log4js config (`enableCallStack: true`); `routes/agents.js` — `GET /agentstatus.html`; `agent/src/metrics.js`; `db.js` — `searchData` |

**Problem.** Every log line captures a stack, and the memory appender keeps 250 of those events. Agent status still loads history per agent in a loop. Agent `dir_size` still uses `execSync` with a shell string (the path is allow-listed). User lookup by email or reset token walks LevelDB. At home-lab scale this is invisible until many agents report at once or a directory walk is large. The unauthenticated agent `GET /` makes it worse by calling `df` on every probe (finding 3).

**Recommendation.** Capture stacks only at debug. Store the last agent status on the agent record so the status page does not re-read history. Replace `execSync` with `execFile`.

**Benefit.** The hub UI and the agent heartbeat stay responsive when logs are busy.

**Estimated effort.** Medium

**Commercial difference.** A commercial service would also want metrics and a profiler. A home lab only needs the event loop not to stall during a backup.

---

### 15. The container is still root, with no healthcheck

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Security |
| Location | `Dockerfile` |

**Problem.** The image runs as root, does not set a user, and has no `HEALTHCHECK`. That matches a lot of home-lab images and means a restore bug or a script path bug can write anywhere in the container. It also means Docker cannot tell a half-started hub from a ready one (finding 9).

**Recommendation.** Run as a non-root user once the volume permissions are documented. Add a healthcheck after `/health` exists. Do not set `NODE_ENV=production` until you are ready for `Secure` cookies, or the HTTP quick start stops working.

**Benefit.** A mistake in restore or script handling has a smaller filesystem. Orchestrators stop sending you to a hub that is still loading jobs.

**Estimated effort.** Medium

**Commercial difference.** Root containers and missing healthchecks fail a platform review. A home lab can stay on root if the data directory is a single volume and you accept that trade.

---

### 16. Vulnerability reports are asked for in public

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Documentation |
| Location | `SECURITY.md` |

**Problem.** The security policy tells people to open a public GitHub issue. For a home-lab tool with a small user base that is a common default, and it means a real token bypass would be public before you can ship a fix.

**Recommendation.** Ask for a private report (GitHub private security advisories, or an email) and keep issues for bugs that are not vulnerabilities.

**Benefit.** You get a chance to ship a fix before the details are in the issue tracker.

**Estimated effort.** Small

**Commercial difference.** A commercial product needs a private channel and a deadline. A home lab can use GitHub's private advisory form without building a PSIRT.

---

### 17. First-user registration still has no password rule

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Medium |
| Category | Security |
| Location | `models/user.js` — `createUser`; `routes/auth.js` — `POST /register.html` |

**Problem.** Invite acceptance requires 8 characters. The first admin account does not. Reset and invite tokens are compared with `===`. There is no rate limit on login. On a LAN, online guessing is slow and noisy. The inconsistent rule is the part that will bite you: the account that can do everything is the one with the weak check.

**Recommendation.** Use the same length check in `createUser`. Compare tokens with `timingSafeEqual`. Add a limiter only if the hub is exposed past the LAN.

**Benefit.** The admin password cannot be a single character, and token comparison does not leak through timing as easily.

**Estimated effort.** Small

**Commercial difference.** Commercial login would also have lockout, breached-password checks, and MFA for the admin. MFA is optional for a home lab and worth it if you forward port 8082.

---

### 18. Settings and the install command still put secrets in front of an admin on purpose

| | |
|---|---|
| Homelab severity | Low |
| Commercial severity | Low |
| Category | Security |
| Location | `views/settings.ejs`; `utils/agentInstallCommand.js` |

**Problem.** Settings password fields now show a mask (`********`) instead of the real SMTP and MQTT passwords, and a blank or unchanged mask does not overwrite the stored secret. That fixed the earlier cleartext-in-the-DOM issue. The deploy command, for `agents.create` only, still includes `--mqttPassword` when MQTT is on, so the password appears in the dialog and in the agent process list during install.

**Recommendation.** Leave the settings mask as it is. Prefer the agent connection token, which the command already passes, and omit the broker password when the broker does not require it. If it does, accept the process-list exposure or have the installer read the password from a file the command creates with mode `0600`.

**Benefit.** Installing an agent does not put the broker password in `ps` when you do not need MQTT auth.

**Estimated effort.** Small

**Commercial difference.** A commercial installer would use a one-time bootstrap token and never the shared broker password. You already issue that install token. The remaining MQTT password is the legacy broker login, not the agent identity.

---

## Quick wins

Safe on a home lab, and they do not require a redesign.

1. Use the invite password rule on the first admin account, and compare reset and invite tokens with `timingSafeEqual` (finding 17).
2. Change install-command, ping, MQTT reconnect, and debug level from GET to POST (finding 5).
3. Restrict agent metric queries to `agents.edit` (finding 4).
4. Bind the agent HTTP server to localhost, and stop `GET /` from publishing MQTT or running `df` (finding 3).
5. Delete `/rest/data` or stop accepting the token on the query string (finding 8).
6. Remove unused npm packages and the dead `DEFAULT_WEBSOCKER_SERVER_PORT` constant (finding 13).
7. Point `SECURITY.md` at a private advisory (finding 16).
8. Delete unused `deriveKey` (finding 7).

## Technical debt

1. Finish startup before `listen`, and add `/health` (finding 9).
2. Set a session `maxAge` so a LAN login expires (finding 2).
3. Hash webhook keys and drop `?key=` (finding 1).
4. Pass an explicit context into route modules instead of adding more globals (finding 11).
5. Replace the agent shell denylist with an argument vector (finding 6).
6. Add a handful of HTTP tests around the permission checks above (finding 12).
7. Run the container as a non-root user once volume ownership is documented (finding 15).
8. Turn call-stack capture off unless the log level is debug (finding 14).

## Architecture improvements

1. **Keep the route split. Stop growing `global`.** `register(app, ctx)` is enough. A home lab does not need a service container.
2. **One process is the product.** LevelDB, a file-backed session secret, and MemoryStore are coherent for a single container. Write that down so the next change does not add Mongo "just in case". The unused `mongoose` and `passport` dependencies are the leftover of that idea.
3. **Treat the agent HTTP port as a local debug port**, not as a second control plane. Jobs and restart should travel over the authenticated WebSocket or MQTT session.
4. **Shell execution stays a boundary.** Script path confinement is done. The remaining step is argv on the agent, not a sandbox product. A commercial offering would add per-tenant isolation, signed plugins, and an allow-list for HTTP nodes. A home lab should not grow that machinery.
5. **Permissions should match the button.** `jobs.edit` runs a classic job. `orchestrations.execute` runs an orchestration, and the viewer preset does not have it. Agent metrics should follow the same idea (finding 4). Splitting `settings.access` back into the old granular settings permissions is not worth it until more than one person administers the hub.

## Performance opportunities

Ranked for a busy evening of backups, not for a large fleet.

1. Stop the agent health check from calling `df` and MQTT on every `GET /` (finding 3). This is the one that will show up if a monitor polls the agent.
2. Stop capturing a stack on every hub log line (finding 14).
3. Stop the agent-status page from reading history once per agent (finding 14).
4. Replace agent `execSync` metric checks with `execFile` (finding 14).
5. Full LevelDB scans for email and token lookup are fine while you have a handful of users. They are the first thing to replace if user count ever leaves "family".

## Security concerns

Ranked for a home lab on a trusted LAN. The commercial column is the same list as a public multi-user service would order it.

| Rank | Home lab | Commercial service |
|---|---|---|
| 1 | Agent HTTP port open on the LAN, with an unauthenticated restart and a debug token written to logs (finding 3) | That port, plus no TLS, no session expiry, and webhook keys in query strings (findings 3, 2, 1) |
| 2 | Webhook keys in the database and in `?key=` if you expose the hub (finding 1) | Same finding, higher impact because the hub is on the internet |
| 3 | A viewer can query agent paths, and `/rest` skips CSRF (finding 4) | View versus measure, and missing CSRF, would be a broken tenant boundary (finding 4) |
| 4 | Sessions do not expire until the browser or the process drops them (finding 2) | Idle timeout and missing `Secure` cookies are release blockers |
| 5 | Legacy hubs still run on `CHANGEIT` until Settings rotates it. Keep `warn`; `strict` blocks that page (finding 7) | A commercial upgrade would re-encrypt before listen, not refuse to start |
| 6 | GET requests that mint an install token (finding 5) | Credential minting on GET |
| 7 | Shell denylist on the agent (finding 6) | Any `bash -c` of user strings |
| 8 | `/rest/data` if the in-memory token ever leaks (finding 8) | Delete the route |
| 9 | Orchestration HTTP nodes as a pivot, which is also a feature (finding 10) | SSRF allow-list |
| 10 | Root container (finding 15) | Non-root, read-only root filesystem, healthcheck |

Items that were critical in November (unauthenticated script write, MQTT password on the viewer page, tokenless agent impersonation, open redirect, job path traversal, the session password hash, and a viewer starting orchestrations) are not on this list.

## Overly complex code, and what should replace it

- **The `global.*` block in `server.js`.** It exists so the extracted routes compile. Replace it with a context object as you touch each file. Do not add another layer of indirection on top.
- **`routes/jobs.js`.** History, about, running jobs, and the scheduler form do not belong in one module. Split when you are already editing one of those screens.
- **`sanitizeCommandParams`.** An argument array replaces it. Extending the denylist is how the newline bug was fixed last time, and it will happen again.
- **`padStringTo256Bits` plus unused `deriveKey`.** New keys are long enough that SHA-256 of the secret is fine. Delete `deriveKey`. A KDF is a commercial requirement, not a home-lab one, as long as the secret is a random 32-byte value and not `CHANGEIT`.
- **`HashMap.js` and the deprecated Level callbacks in `db.js`.** `Map` and the async functions are enough. Leftovers from the pre-async hub.
- **Vendored jQuery, Materialize, and pnotify.** Leave them. New screens should not add `innerHTML` or `M.toast({html})`. `views/agentstatus.ejs` still uses both. That is a XSS footgun if an agent name can contain HTML, and it is local to users who can already create agents.
- **Positional `upsertSchedule`.** One object when you next add a schedule field. Not urgent.

## Overall score

Scores are for a home lab on one machine. The commercial column is the score a product review would give the same tree if it were offered as an internet service without further work.

| Area | Home lab | Commercial, as shipped | Why |
|---|---|---|---|
| Architecture | 6 | 4 | Routes, a shared agent protocol, and a real key file are in place. Implicit globals and a 1,170-line jobs module are the ceiling. |
| Code quality | 6 | 5 | New helpers (`safeRedirect`, script paths, key rotation, zip extraction) are clear and tested. Older route bodies are still long, use `var`, and close over globals. |
| Performance | 6 | 5 | Fine for a handful of agents. The agent health check and hub log stacks are the first stalls. No job-runner algorithm problem. |
| Security | 7 | 4 | The unauthenticated script write, the viewer MQTT password, tokenless agents, the session password hash, and viewer execute are gone. What remains is LAN agent HTTP, webhook keys, and a viewer who can query agent paths. Those are serious on the public internet and manageable at home. |
| Test coverage | 6 | 4 | The security helpers from this round have unit tests. HTTP permission checks and the route modules are still untested. |
| Maintainability | 6 | 4 | A change to auth or scripts has a file to open. Understanding startup still means reading `server.js` and knowing which names are global. Dead dependencies add noise. |

**Home lab overall: 6.5 / 10.** Good enough to keep running at home, and clearly safer than the November tree. The next work that is worth doing is the agent HTTP port, webhook keys, and finishing startup before listen.

**Commercial overall: 4 / 10.** The same tree would need TLS-by-default, session expiry, hashed webhook secrets, no management port on `0.0.0.0`, metric queries that are not "view", HTTP tests, and a non-root image before it matched what a buyer would expect. Those are product decisions, not a reason to rebuild the home-lab design around them.
