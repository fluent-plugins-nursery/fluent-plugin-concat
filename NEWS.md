# ChangeLog

## v2.7.0

### Fixes

* Fix timeout flush truncating tags that contain a colon (#157)
* Fix shutdown flush joining partial metadata parts out of order (#160)
* Fix streams mixing when the tag or identity contains a colon (#161)
* Fix timeout flush stopping when a `partial_ordinal` cannot be converted (#164)
* Fix events lost when the timeout flush races with incoming events (#165)
* Fix records without the CRI logtag being joined into the next record (#169)
* Fix partial metadata streams mixing when the identity and partial ID join to the same string (#172)
* Fix stream state growing without limit when `flush_interval` is 0 (#173)
* Keep the timestamp of a standalone line after a multiline with `use_first_timestamp` (#174)
* Fix NoMethodError when a record is bigger than `buffer_limit_size` (#176)
* Keep the time of the overflowing record with `buffer_overflow_method new` and `use_first_timestamp` (#177)

### Incompatibilities

* `use_partial_cri_logtag true` now requires `partial_cri_logtag_key`. Without it, `configure` raises `Fluent::ConfigError`. Such a config could not concatenate records before. (#171)
* Records flushed by timeout or at shutdown no longer have the partial fields, as with a normal flush. For example, the CRI `logtag` and `stream` keys are removed. `keep_partial_key` and `keep_partial_metadata` keep the fields as before, except the CRI `stream` key, which is always removed. (#175)

## v2.6.2

### Fixes

* Fix unbounded growth of stream state in timeout handling (#150)
* docs: clarify timeout handling to prevent silent log loss

## v2.6.1

### Fixes

* Fix NoMethodError when calculating bytesize of non-string record values. See #136

## v2.6.0

### Improvements

* Support `buffer_limit_size`, `buffer_overflow_method` to change behavior when buffer overflow. See #68

## v2.5.0

### Improvements

* adds `partial_metadata_format` to support Docker 20.10 journald log driver improvements [moby/moby#41407](https://github.com/moby/moby/pull/41407) 

## v2.3.0

### Improvements

* Support `partial_key`, `partial_value` to concatenate split log lines. See #46, #52

## v2.2.3

### Fixes

* Fix a bug that `@timeout_map` will be updated while traversing it. See #49

## v.2.2.2

### Fixes

* #48

## v2.2.1

### Fixes

* #45

## v2.2.0

### Fixes

* #43

## v2.0.0

* Use Fluentd v0.14 API and drop Fluentd v0.12 or earlier support

## v0.6.2

### Fixes

* Handle timeout event properly when buffer is empty
* Match both `multiline_start_regexp` and `multiline_end_regexp` properly

## v0.6.0

### Improvements

* Wait next line forever when `flush_interval` is 0
* Add `use_first_timestamp`

### Incompatibilities

* Flush buffer when match both `multiline_start_regexp` and `multiline_end_regexp`
