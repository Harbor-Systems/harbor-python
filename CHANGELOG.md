# CHANGELOG

<!-- version list -->

## v1.7.0 (2026-11-29)

### Chores

- Fix lint (codespell, mypy on tests)
  ([#10](https://github.com/Harbor-Systems/harbor-python/pull/10),
  [`9d8126c`](https://github.com/Harbor-Systems/harbor-python/commit/9d8126c5f13702dcb221504b5fed4a4a6d4bf708))

### Documentation

- Note that AI features need a Harbor subscription
  ([#10](https://github.com/Harbor-Systems/harbor-python/pull/10),
  [`9d8126c`](https://github.com/Harbor-Systems/harbor-python/commit/9d8126c5f13702dcb221504b5fed4a4a6d4bf708))

### Features

- Add camera settings setters, cry detection and richer event parsing
  ([#10](https://github.com/Harbor-Systems/harbor-python/pull/10),
  [`9d8126c`](https://github.com/Harbor-Systems/harbor-python/commit/9d8126c5f13702dcb221504b5fed4a4a6d4bf708))


## v1.6.1 (2026-11-29)

### Bug Fixes

- Make the semantic-release PR check exercise the real build
  ([#11](https://github.com/Harbor-Systems/harbor-python/pull/11),
  [`69d4adc`](https://github.com/Harbor-Systems/harbor-python/commit/69d4adc4f8b4c4a946bd61d89211eaf1a34c2ec2))

- Support metadata 2.5 when publishing
  ([#9](https://github.com/Harbor-Systems/harbor-python/pull/9),
  [`57e696a`](https://github.com/Harbor-Systems/harbor-python/commit/57e696ab0b12589218f95810a5fb6607044ad491))


## v1.6.0 (2026-08-25)

### Features

- Improve event logic so it matches better with HA
  ([#8](https://github.com/Harbor-Systems/harbor-python/pull/8),
  [`1a92602`](https://github.com/Harbor-Systems/harbor-python/commit/1a92602c2a5d81fca50830a51ca3713b8cfd3a96))


## v1.5.0 (2026-07-26)

### Features

- Update some models and commands ([#7](https://github.com/Harbor-Systems/harbor-python/pull/7),
  [`f923e68`](https://github.com/Harbor-Systems/harbor-python/commit/f923e689bc17f6a06e849393d35f1d639966d84c))


## v1.4.0 (2026-07-22)

### Features

- Add some extra commands ([#6](https://github.com/Harbor-Systems/harbor-python/pull/6),
  [`336f0fc`](https://github.com/Harbor-Systems/harbor-python/commit/336f0fcc77b2bb2b056f9441e7650103bc6c3ec3))


## v1.3.0 (2026-07-10)

### Features

- Update pypi information and readme
  ([`d83bf6b`](https://github.com/Harbor-Systems/harbor-python/commit/d83bf6bb298d2e9f8f30bc73e92c45925bca7c88))


## v1.2.1 (2026-07-09)

### Bug Fixes

- Typing for message_handler ([#5](https://github.com/Harbor-Systems/harbor-python/pull/5),
  [`a7f50f4`](https://github.com/Harbor-Systems/harbor-python/commit/a7f50f4dd4011a5e0010e98f1f83319269bf8bf5))


## v1.2.0 (2026-07-09)

### Bug Fixes

- Map unrecognized enum values to a known "unknown" member
  ([#3](https://github.com/Harbor-Systems/harbor-python/pull/3),
  [`ca61335`](https://github.com/Harbor-Systems/harbor-python/commit/ca61335cea1e6479a67fda0b67ffcacfa50637bc))

### Features

- Add get_setting command and run it on startup
  ([#4](https://github.com/Harbor-Systems/harbor-python/pull/4),
  [`5a1deca`](https://github.com/Harbor-Systems/harbor-python/commit/5a1deca140fcfdb713d88ef85c752251b88b414b))


## v1.1.0 (2026-07-07)

### Bug Fixes

- Address Copilot review feedback
  ([`a992186`](https://github.com/Harbor-Systems/harbor-python/commit/a992186731a69cf44127cefc46f44dbef25e0d55))

### Features

- Accept in-memory PEM cert/key material in HarborCameraConfig
  ([`6805c75`](https://github.com/Harbor-Systems/harbor-python/commit/6805c75a7a3e1f0c35e6b6df8149fa269d917c1c))

- Debounce connection-state callbacks with a configurable grace period
  ([`bb59013`](https://github.com/Harbor-Systems/harbor-python/commit/bb59013a4df7d23d118ffe99f832617413048a86))

- Normalize speaker_state and stream_quality to lowercase values
  ([`ebda385`](https://github.com/Harbor-Systems/harbor-python/commit/ebda38505b8e2c854335e0db95f990fb5179306f))


## v1.0.0 (2026-07-03)

- Initial Release
