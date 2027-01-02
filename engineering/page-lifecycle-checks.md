# Page lifecycle checks

These checks are the evidence behind the [page lifecycle guide](../docs/page-lifecycle.md). The [manual steps](../test/packed/page-lifecycle-manual.md) repeat the checks on a phone. [All but the change of network ran on Android](#checks-on-an-android-phone) and matched the expected results. Switching Wi-Fi off and on replaced that step. The [checks on an iPhone](#checks-on-an-iphone) used the Home Screen in place of another application, and had no change of network.

The `browsers` job in `.github/workflows/ci.yml` runs once for each of Chromium, Firefox and WebKit on `ubuntu-26.04`. It runs on the weekly schedule, on a manual run of the workflow, and on a pull request that changes a file under `src`, `test/packed` or `test/experiments`, or one of `tsconfig.json`, `package.json`, `pnpm-lock.yaml`, `.node-version` and `.github/workflows/ci.yml`. It does not run on a push to `main`, and it is not a required check. The job step "Run the page lifecycle check" runs `test/packed/page-lifecycle.sh`, which starts Mosquitto with a WebSocket listener and drives the packed adapter through a TCP proxy. The proxy counts connections and can make them stop answering.

The results below are from the `browsers` jobs of [run 46144703278](https://github.com/dvkam/mqtt/actions/runs/46144703278) on 28 November 2026, with Playwright 1.65.1, Chrome for Testing 159.0.8154.6, Firefox 159.0 and WebKit 27.2. Every client had a `timeoutMs` of 1,000. The same checks passed in the same three builds in a local Ubuntu 24.04 container.

## A navigation away and back

`test/packed/page-lifecycle.ts` runs in all three browsers. It navigates three pages to another page, waits and calls `page.goBack()`: a page without a client, a page with a connected client, and a page whose client waits for its retry timer and so holds no WebSocket.

| | Chromium 159.0.8154.6 | Firefox 159.0 | WebKit 27.2 |
| --- | --- | --- | --- |
| `page.goBack()` restored the page from the back-forward cache | Yes, all three pages | No, none of them | No, none of them |
| Events when the page left | `pagehide` with `persisted` true, `visibilitychange` to hidden, `freeze` | `pagehide` with `persisted` false, `visibilitychange` to hidden | `pagehide` with `persisted` false, `visibilitychange` to hidden |
| Events when the page came back | `resume` while hidden, `visibilitychange` to visible, `pageshow` with `persisted` true | A new document loaded | A new document loaded |
| WebSocket of the connected page | The proxy still held the connection 2 seconds after the navigation. After the restore, the WebSocket fired `error` and the session ended with `ERR_MQTT_TRANSPORT` | The WebSocket fired `close` before `pagehide`, and the client armed its retry timer in the page that was unloading. The proxy saw the connection close 4 milliseconds after the navigation started | The page recorded no WebSocket event before `pagehide`. The proxy saw the connection close 3 milliseconds after the navigation started |
| Adapter | One check on the `visibilitychange`, outcome `retried`, for the connected and for the waiting client | No return. The page that was unloading opened no connection | No return. The page that was unloading opened no connection |
| Next session | Connected 104 milliseconds after the return, although the backoff drew 10 to 20 seconds | The new document opened one connection | The new document opened one connection |

Chromium sent no `Page.backForwardCacheNotUsed` event. Playwright starts Chromium with `--disable-back-forward-cache`, so the check removes that switch. The headless shell, Playwright's default Chromium, still refuses the cache with the reasons `BackForwardCacheDisabledForDelegate` and `BrowsingInstanceNotSwapped`, so the check launches the `chromium` channel in new headless mode.

Playwright's Firefox and WebKit builds do not use the back-forward cache. The page without a client received `pagehide` with `persisted` false in both, so the open WebSocket is not the reason. The `playwright.cfg` of the Firefox build sets `fission.bfcacheInParent` to false, and its comment says that the build also turns the cache off in content through a docShell property. A Firefox started with the preference `browser.sessionhistory.max_total_viewers` at 8 still unloaded that page. With `fission.bfcacheInParent` true as well, `page.goBack()` did not finish within 20 seconds. Playwright has no launch option for the WebKit setting. The check asserts the unload in both browsers, so it fails when a later Playwright build starts to cache the page.

The remaining steps dispatch `visibilitychange` with a replaced `document.visibilityState` getter, because a page that Playwright launched stays visible. They passed in all three browsers:

- A connection that stops answering while the page is hidden ends at the ping deadline after the return. The next session connected 1,112, 1,113 and 1,111 milliseconds after the return in Chromium, Firefox and WebKit.
- A QoS 1 publication on a connection that stops answering rejected with `ERR_MQTT_TIMEOUT` after 1,001, 1,001 and 1,002 milliseconds while the page was hidden. The return then started the next attempt at once. The next session connected 111, 113 and 114 milliseconds after the return, and its `connected` event listed the publication as uncertain.
- A dispatched `pagehide` and `pageshow` with `persisted` true on a healthy session ran one check with the trigger `pageshow` and the outcome `answered`, and opened no connection.
- Each return reported one event, and each session opened one connection.

## A hidden, frozen or discarded tab in Chromium

`test/packed/page-lifecycle-hidden.ts` is the hidden tab check. It runs in the Chromium job only. A page that Playwright launched cannot be hidden. Playwright turns on focus emulation for every page, which keeps `document.visibilityState` at `visible` behind another tab, and it passes `--disable-background-timer-throttling`, `--disable-backgrounding-occluded-windows` and `--disable-renderer-backgrounding`. Removing the three switches and turning focus emulation off from a second DevTools session left the page visible, in new headless mode and in a window under Xvfb. Since Playwright 1.66 that also holds for a browser that Playwright only connects to with `noDefaults`, and the maintainers [declined an option for it](https://github.com/microsoft/playwright/issues/44903). So the hidden tab check starts the Chromium binary itself in new headless mode, with none of Playwright's switches, and speaks the DevTools protocol without Playwright. A second tab in front then hides the tab of the client, and the browser fires `visibilitychange` itself. The hidden tab check also passed with Chromium 161.0.8219.4 from Playwright 1.66.1, with Chromium 158.0.8127.36 and in a window under Xvfb with `MQTT_TEST_HEADED=1`.

- **Timers once a second.** Three timers of 10 milliseconds in a row took 30 milliseconds in the visible tab and 2,195 in the hidden one. A QoS 1 publication on a connection that stopped answering rejected with `ERR_MQTT_TIMEOUT` after 1,997 milliseconds in the hidden tab. The retry timer of 10 to 20 seconds then started no attempt for 1,500 milliseconds. The return fired `visibilitychange`, the adapter reported `retried` once, and the next session connected 110 milliseconds after the return with the publication listed as uncertain.
- **A silent connection.** A connection that stopped answering opened no new connection while the tab stayed hidden for 1,500 milliseconds. After the return, the ping ended the session and the next session connected after 1,113 milliseconds.
- **Timers once a minute.** The switch `--enable-features=IntensiveWakeUpThrottling:grace_period_seconds/10` shortens the 5 minutes to 10 seconds. A client with a retry delay of 200 milliseconds faced a proxy that accepted each connection and stayed silent. The check returned to the tab twice. The first time, an attempt was 3,000 milliseconds past its deadline of 1,000 milliseconds. The adapter reported `connecting`, the deadline ended the attempt, and the next session connected 255 milliseconds after the return. The second time, one attempt had stayed open for 10,016 milliseconds, and the retry timer of 200 milliseconds was 3,010 milliseconds overdue. The adapter reported `retried`, and the next session connected 104 milliseconds after the return.
- **A frozen tab.** The DevTools command `Page.setWebLifecycleState` froze the hidden tab for 3 seconds. The page fired `freeze` and, after the command with `active`, `resume` while it was still hidden. The proxy held the connection through the freeze. On resume, the WebSocket of a healthy session fired `error`, the session ended with `ERR_MQTT_TRANSPORT`, and the adapter ran no check, because the tab was still hidden. A QoS 1 publication that was pending through the freeze rejected with `ERR_MQTT_TRANSPORT` 3,003 milliseconds after it was sent. The return to the tab then reported `retried` once, and the next session connected 114 and 115 milliseconds after it.
- **A discarded tab.** Chromium discards no tab that has a DevTools session, and the steps above need one. So a second Chromium loads an extension with `--load-extension`, and a DevTools connection to the extension's service worker calls `chrome.tabs.discard` for the hidden tab, as a tab manager extension does. The tab posts its log to the test server. It received `pagehide` with `persisted` false, and the proxy saw its connection close 12 milliseconds after the call. It opened no connection for 1,500 milliseconds. After `Target.activateTarget`, the tab loaded again with `document.wasDiscarded` true, its log held one `connected` entry with generation 1, and it opened one connection, 130 milliseconds after the return. Opening `chrome://discards`, which can discard a tab too, crashed Chrome for Testing 159.0.8154.6.

## Checks on an Android phone

On 29 December 2026 the [manual checks](../test/packed/page-lifecycle-manual.md) ran on a OnePlus 2 with Android 11, a community build of /e/OS, and a development build of Chromium 162. The page and the packed library were unchanged.

| Step | Runs | Page events | Outcome |
| --- | ---: | --- | --- |
| Another application, 30 seconds | 3 | Hidden, visible | `answered`, same session |
| Another application, 6 minutes | 2 | Hidden, `freeze` after 60 seconds, visible, `resume` | `retried`, connected 144 and 159 milliseconds after the return |
| Screen locked, 1 minute | 3 | Hidden, `freeze` after 60 seconds, visible, `resume` | `retried`, connected 146 to 166 milliseconds after the return |
| Airplane mode, 10 seconds, page visible | 3 | None | The retry timer reconnected. A later switch to another application and back reported `answered` |
| Wi-Fi off for 30 seconds, page in the background | 3 | Hidden, visible | The retry timer reconnected before the return, which reported `answered` |
| Another page and back | 3 | A new document loaded | No return, and one new connection |

In the two 6 minute runs of the table the broker closed the connection about 131 seconds after the page was hidden, because no PINGREQ came. The page noticed it when it resumed. The client had no Will. Chromium did not restore the page from the back-forward cache and hid the reason, which it reported as `masked`.

A copy of the page with `resume: true` also exchanged one numbered QoS 1 message each second with a Node client in both directions, one run for each step except the last. Up to the highest number that arrived, no message was missing without an error, and none arrived twice. In the Wi-Fi run the page had 44 calls waiting for the next session. They all published at once after the outage. 32 succeeded, and `publish()` rejected 12 with `ERR_MQTT_CAPACITY`.

## Checks on an iPhone

### Safari 27.3.1

On 1 January 2027 three of the [manual checks](../test/packed/page-lifecycle-manual.md) ran once in Safari 27.3.1 on an iPhone. The package was the build for the first release candidate, without polyfills. The page had the same two clients as [the earlier series](#safari-on-ios-1712). The table gives the time from the page event of the return to `connected` for each client.

| Step | Page events | Outcome | Client of the manual checks | Client with `resume` |
| --- | --- | --- | ---: | ---: |
| Home Screen, 32 seconds | Hidden, visible | `retried` | 320 milliseconds | 307 milliseconds |
| Screen locked, 71 seconds | Hidden, visible | `retried` | 188 milliseconds | 354 milliseconds |
| Home Screen, 6 minutes and 35 seconds | Hidden, visible | `retried` | 278 milliseconds | 410 milliseconds |

- The proxy saw both connections close 3.1 to 3.2 seconds after the page was hidden. The page noticed the loss only when it came back.
- The client with `resume` continued its session each time. All 94 numbered messages from the page arrived once. `publish()` rejected three of them with `ERR_MQTT_TRANSPORT`, one at each return, and the resumed session sent those again.
- The page received every number from 1 to 587, also the ones sent during its absences. Six arrived a second time with `dup: true`, which QoS 1 allows.
- Airplane mode, the return from another page and a change of network were not part of this series.

### Safari on iOS 17.1.2

On 29 December 2026 the [manual checks](../test/packed/page-lifecycle-manual.md) ran in Safari on an iPhone with iOS 17.1.2. Safari 17.1 has neither `Promise.withResolvers` nor `AbortSignal.any`, which the package uses, so this version is older than [the supported ones](../docs/support.md). In the first series the test page added both functions before it loaded the package at `a2786ed`. The second series ran an experimental build with fallbacks for both, which was not merged.

Two clients ran on one page. The first is the client of the manual checks. The second has the default retry policy and `resume: true`, and exchanged one numbered QoS 1 message each second with a Node client in both directions. The table gives the time from the page event of the return to `connected` for the second client.

| Step | Runs | Page events | Outcome |
| --- | ---: | --- | --- |
| Home Screen, 35, 69 and 126 seconds | 3 | Hidden, visible | `retried`, connected after 644, 345 and 356 milliseconds |
| Screen locked, 1 minute | 1 | Hidden, visible | `retried`, connected after 296 milliseconds |
| Home Screen, 6 minutes | 1 | Hidden, visible | `retried`, connected after 364 milliseconds |
| Airplane mode, page visible | 2 | `online` when the network came back | The retry timer reconnected |
| Another page and back | 2 | `pagehide` and `pageshow` with `persisted` true | `retried`, connected after 177 and 164 milliseconds |

- The proxy saw Safari close the connections 1.1 to 2.2 seconds after the page was hidden, and at once when the user opened another page. The adapter sends no DISCONNECT then. Neither client had a Will. A broker that detects such a loss publishes [the Will](../docs/will-message.md) after its Will Delay Interval or when the session ends, whichever comes first, unless the client continues the session before that. The page noticed the loss only when it came back.
- Safari kept the page with its open WebSockets in the back-forward cache. On the return, `visibilitychange` came before `pageshow`, and the clients reported "MQTT WebSocket failed".
- After each return from that cache, `window` received an `error` event with the message "Script error.". It had no file name and no error object in the second series, and the first recorded only the message. A page with a plain WebSocket and without this package got the same event on both of its returns, 16 and 13 milliseconds after `pageshow`. Its WebSocket reported `error` and then `close` with code 1006.
- Safari sent no `freeze` or `resume`.
- The client of the manual checks gives up after five attempts without a stable session. In the first series it reconnected after both outages in airplane mode, stopped with `exhausted` on the return from the other page and stayed stopped for the 6 minute step. The second client kept retrying.
- The test server restarted after each series. Before each restart no number was missing. In the first series the numbers 1 to 250 from the page and 1 to 725 to it arrived. Four and three of them arrived twice, which QoS 1 allows. In the second series 1 to 38 and 1 to 113 arrived, and one number twice. `publish()` rejected calls that had no answer with `ERR_MQTT_TRANSPORT` or `ERR_MQTT_TIMEOUT`, and the resumed session sent those messages again. The second restart came during the absence of 126 seconds, so these counts exclude that step.

## Tests without a browser

`test/page-lifecycle.test.ts` covers the adapter with fake timers and event targets in Node. A ten-minute freeze moves the clock with `clock.jump` of the fake timers, so no timer runs during the pause and each overdue timer runs once at its end. The freeze tests run in both orders: the return before the overdue timers, and the overdue timers before the return. The fake clock runs the overdue timers one after another in one task, while a browser runs each in its own task. Other tests cover hidden to visible, the Chromium restore order, `pageshow` with `persisted` true, repeated events, an open attempt, a client that stopped while away, a ping of the application, `checkAfterMs` and the stop function. `test/reconnect.test.ts` covers `retryNow()`.

## System sleep

A visible page can sleep with the machine without a change of visibility, a `freeze` or a DOM `resume`. In a [Linux guest](../docs/system-sleep.md) the visible Electron renderer reported `retrying` with `ERR_MQTT_TRANSPORT` during suspend, even for the short sleep that the TCP connections survived. The page stayed visible. The adapter saw no return. After wake the retry timer continued, and `connected` followed. Forwarding [the main process notification](../docs/recipes/electron.md#wake-after-sleep) let the renderer start that retry sooner.

A browser can also keep a socket that no longer gets answers. Until a page event or an explicit check, the client relies on socket errors, operation deadlines and [Keep Alive](../docs/deadlines.md#keep-alive). A timer on a clock that stops in sleep can have most of its delay left at wake.

## Gaps

No automated check covers these:

- The back-forward cache of Firefox, and of Safari outside [the checks on an iPhone](#checks-on-an-iphone). Playwright's builds of both unload the page, as the table above shows. Whether Firefox caches a page with an open WebSocket, when the socket closes and in which order `pageshow` and `visibilitychange` fire are unknown here. The adapter needs only one of the two events, and it does not need `freeze` or `resume`.
- Timer throttling in Firefox and Safari, and a tab that Chromium freezes or discards by its own rules. The hidden tab check freezes and discards the tab on command, and it shortens the 5 minutes before one wake-up a minute to 10 seconds.
- System sleep in a standalone browser. The guest check covers Electron on Linux. CI uses fake clocks and page events only for this case.
- Firefox on Android. Nobody has run the manual checks there. In [Safari 27.3.1](#safari-2731) airplane mode, the return from another page and a change of network are open. The [checks on Android](#checks-on-an-android-phone) used an old phone, a community build of the system and a development build of Chromium, and no change between two networks. A current phone can freeze and discard pages by other rules.
- Mobile browsers in CI. Playwright's device emulation sets the viewport, the user agent and touch input of a desktop browser. It does not background the application, lock the screen or suspend the process, so it shows nothing about a phone's page lifecycle.
