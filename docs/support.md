# Supported platforms

The last column says what CI checks. Other versions may work, but nobody checks them.

| Part | Supported | Checked in CI |
| --- | --- | --- |
| Protocol | MQTT 5 | Both brokers below and scripted peers. MQTT 3.1.1 is not supported. |
| Node | 24.24.0 or later in the 24.x line, 26.13.0 or later in the 26.x line | The test suite on both minimums, on Ubuntu. Windows and the installed package run on 26.13.0. |
| Operating system | Ubuntu 26.04 and Windows | The test suite on both. The installed package on Ubuntu. |
| Browser | Chrome 136, Firefox 138 and Safari 26, or later | Chromium, Firefox and WebKit from Playwright, weekly, in a manual run, and for a pull request that changes the source, the packed checks or the build setup. The minimums come from [the language features](toolchain-baseline.md) and are not tested. |
| Broker | Any MQTT 5 broker | Eclipse Mosquitto 2.0.22 and EMQX 6.1.1. [Packed broker checks](packed-broker.md) |
| TypeScript | 7.0.2 or later | 7.0.2 and 7.1.0-beta |
| Bundler | Any that reads `exports` in `package.json` | Vite 8 for browsers and for server-side rendering |
| Module format | ES modules | A static import, and `import('mqtt')` from CommonJS code. `require('mqtt')` fails. |

The package follows semantic versioning. While the version starts with 0, a minor release can change the public API or raise a minimum in this table. [The changelog](../CHANGELOG.md) says so.

Report a problem in the [issues](https://github.com/dvkam/mqtt/issues) of the repository. Remove credentials and private payloads first.
