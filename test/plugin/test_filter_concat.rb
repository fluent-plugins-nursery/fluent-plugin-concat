require "helper"
require "fluent/test/driver/filter"
require "fluent/plugin/output"

class FilterConcatTestCaptureOutput < Fluent::Plugin::Output
  Fluent::Plugin.register_output("concat_test_capture", self)

  attr_reader :messages

  def initialize
    super
    @messages = []
  end

  def process(_tag, es)
    es.each {|_time, record| @messages << record["message"] }
  end
end

class FilterConcatTest < Test::Unit::TestCase
  def setup
    Fluent::Test.setup
    @time = Fluent::Engine.now
  end

  CONFIG = %[
    key message
    n_lines 3
  ]

  def create_driver(conf = CONFIG)
    Fluent::Test::Driver::Filter.new(Fluent::Plugin::ConcatFilter).configure(conf, syntax: :v1)
  end

  def filter(conf, messages, wait: nil)
    d = create_driver(conf)
    yield d if block_given?
    d.run(default_tag: "test") do
      sleep 0.1 # run event loop
      messages.each do |message|
        d.feed(@time, message)
      end
      sleep wait if wait
    end
    d.filtered_records
  end

  def filter_with_time(conf, messages, wait: nil)
    d = create_driver(conf)
    yield d if block_given?
    d.run(default_tag: "test") do
      sleep 0.1 # run event loop
      messages.each do |time, message|
        d.feed(time, message)
      end
      sleep wait if wait
    end
    d.filtered
  end

  sub_test_case "config" do
    test "empty" do
      assert_raise(Fluent::ConfigError.new("'key' parameter is required")) do
        create_driver("")
      end
    end

    test "exclusive" do
      assert_raise(Fluent::ConfigError.new("n_lines and multiline_start_regexp/multiline_end_regexp are exclusive")) do
        create_driver(<<-CONFIG)
          key message
          n_lines 10
          multiline_start_regexp /^start/
        CONFIG
      end
    end

    test "either" do
      assert_raise(Fluent::ConfigError.new("Either n_lines, multiline_start_regexp, multiline_end_regexp, partial_key, use_partial_metadata or use_partial_cri_logtag is required")) do
        create_driver(<<-CONFIG)
          key message
        CONFIG
      end
    end

    test "partial_key with n_lines" do
      assert_raise(Fluent::ConfigError.new("partial_key and n_lines are exclusive")) do
        create_driver(<<-CONFIG)
          key message
          n_lines 10
          partial_key partial_message
        CONFIG
      end
    end

    test "partial_key with multiline_start_regexp" do
      assert_raise(Fluent::ConfigError.new("partial_key and multiline_start_regexp/multiline_end_regexp are exclusive")) do
        create_driver(<<-CONFIG)
          key message
          multiline_start_regexp /xxx/
          partial_key partial_message
        CONFIG
      end
    end

    test "partial_key with multiline_end_regexp" do
      assert_raise(Fluent::ConfigError.new("partial_key and multiline_start_regexp/multiline_end_regexp are exclusive")) do
        create_driver(<<-CONFIG)
          key message
          multiline_end_regexp /xxx/
          partial_key partial_message
        CONFIG
      end
    end

    test "partial_key is specified but partial_value is missing" do
      assert_raise(Fluent::ConfigError.new("partial_value is required when partial_key is specified")) do
        create_driver(<<-CONFIG)
          key message
          partial_key partial_message
        CONFIG
      end
    end

    test "use_partial_cri_logtag is specified but partial_cri_logtag_key is missing" do
      assert_raise(Fluent::ConfigError.new("partial_cri_logtag_key is required when use_partial_cri_logtag is specified")) do
        create_driver(<<-CONFIG)
          key message
          use_partial_cri_logtag true
          partial_cri_stream_key stream
        CONFIG
      end
    end

    test "partial_cri_logtag_key is not required when use_partial_metadata selects the mode" do
      assert_nothing_raised do
        create_driver(<<-CONFIG)
          key message
          use_partial_metadata true
          use_partial_cri_logtag true
        CONFIG
      end
    end

    test "n_lines" do
      d = create_driver
      assert_equal(:line, d.instance.instance_variable_get(:@mode))
    end

    test "multiline_start_regexp" do
      d = create_driver(<<-CONFIG)
        key message
        multiline_start_regexp /^start/
      CONFIG
      assert_equal(:regexp, d.instance.instance_variable_get(:@mode))
    end

    test "multiline_end_regexp" do
      d = create_driver(<<-CONFIG)
        key message
        multiline_end_regexp /^end/
      CONFIG
      assert_equal(:regexp, d.instance.instance_variable_get(:@mode))
    end

    test "use_partial_cri_logtag" do
      d = create_driver(<<-CONFIG)
        key message
        use_partial_cri_logtag true
        partial_cri_logtag_key logtag
      CONFIG
      assert_equal(:partial_cri, d.instance.instance_variable_get(:@mode))
    end
  end

  sub_test_case "lines" do
    test "filter" do
      messages = [
        { "host" => "example.com", "message" => "message 1" },
        { "host" => "example.com", "message" => "message 2" },
        { "host" => "example.com", "message" => "message 3" },
      ]
      expected = [
        { "host" => "example.com", "message" => "message 1\nmessage 2\nmessage 3" }
      ]
      filtered = filter(CONFIG, messages)
      assert_equal(expected, filtered)
    end

    test "filter excess" do
      messages = [
        { "host" => "example.com", "message" => "message 1" },
        { "host" => "example.com", "message" => "message 2" },
        { "host" => "example.com", "message" => "message 3" },
        { "host" => "example.com", "message" => "message 4" },
      ]
      expected = [
        { "host" => "example.com", "message" => "message 1\nmessage 2\nmessage 3" }
      ]
      filtered = filter(CONFIG, messages)
      assert_equal(expected, filtered)
    end

    test "filter 2 groups" do
      messages = [
        { "host" => "example.com", "message" => "message 1" },
        { "host" => "example.com", "message" => "message 2" },
        { "host" => "example.com", "message" => "message 3" },
        { "host" => "example.com", "message" => "message 4" },
        { "host" => "example.com", "message" => "message 5" },
        { "host" => "example.com", "message" => "message 6" },
      ]
      expected = [
        { "host" => "example.com", "message" => "message 1\nmessage 2\nmessage 3" },
        { "host" => "example.com", "message" => "message 4\nmessage 5\nmessage 6" },
      ]
      filtered = filter(CONFIG, messages)
      assert_equal(expected, filtered)
    end
    
    test "missing keys" do
      messages = [
        { "host" => "example.com", "message" => "message 1" },
        { "host" => "example.com", "message" => "message 2" },
        { "host" => "example.com", "message" => "message 3" },
        { "host" => "example.com", "message" => "message 4" },
        { "host" => "example.com", "message" => "message 5" },
        { "host" => "example.com", "message" => "message 6" },
        { "host" => "example.com", "somekey" => "message 7" },
      ]
      expected = [
        { "host" => "example.com", "message" => "message 1\nmessage 2\nmessage 3" },
        { "host" => "example.com", "message" => "message 4\nmessage 5\nmessage 6" },
        { "host" => "example.com", "somekey" => "message 7" },
      ]
      filtered = filter(CONFIG, messages)
      assert_equal(expected, filtered)
    end

    test "stream identity" do
      messages = [
        { "container_id" => "1", "message" => "message 1" },
        { "container_id" => "2", "message" => "message 2" },
        { "container_id" => "1", "message" => "message 3" },
        { "container_id" => "2", "message" => "message 4" },
        { "container_id" => "1", "message" => "message 5" },
        { "container_id" => "2", "message" => "message 6" },
      ]
      expected = [
        { "container_id" => "1", "message" => "message 1\nmessage 3\nmessage 5" },
        { "container_id" => "2", "message" => "message 2\nmessage 4\nmessage 6" },
      ]
      filtered = filter(CONFIG + "stream_identity_key container_id", messages)
      assert_equal(expected, filtered)
    end

    test "stream identity with colons in the tag and the identity value" do
      d = create_driver(%[
        key message
        n_lines 2
        stream_identity_key container_id
      ])
      d.run do
        sleep 0.1 # run event loop
        d.feed("app:web", @time, { "container_id" => "1", "message" => "from app:web" })
        d.feed("app", @time, { "container_id" => "web:1", "message" => "from app" })
        d.feed("app:web", @time, { "container_id" => "1", "message" => "again from app:web" })
      end
      expected = [
        { "container_id" => "1", "message" => "from app:web\nagain from app:web" },
      ]
      assert_equal(expected, d.filtered_records)
    end

    test "timeout" do
      messages = [
        { "container_id" => "1", "message" => "message 1" },
        { "container_id" => "1", "message" => "message 2" },
      ]
      filtered = filter(CONFIG + "flush_interval 2s", messages, wait: 3) do |d|
        errored = { "container_id" => "1", "message" => "message 1\nmessage 2" }
        mock(d.instance.router).emit_error_event("test", anything, errored, anything)
      end
      assert_equal([], filtered)
    end

    test "timeout with timeout_label" do
      messages = [
        { "container_id" => "1", "message" => "message 1" },
        { "container_id" => "1", "message" => "message 2" },
      ]
      filtered = filter(CONFIG + "flush_interval 2s\ntimeout_label @TIMEOUT", messages, wait: 3) do |d|
        errored = { "container_id" => "1", "message" => "message 1\nmessage 2" }
        event_router = mock(Object.new).emit("test", anything, errored)
        mock(Fluent::Test::Driver::TestEventRouter).new(anything) { event_router }
      end
      assert_equal([], filtered)
    end

    test "timeout with a tag containing colons" do
      tag = "C:/temp/foo.log"
      d = create_driver(CONFIG + "flush_interval 2s")
      errored = []
      stub(d.instance.router).emit_error_event do |error_tag, _time, record, _error|
        errored << [error_tag, record]
      end
      d.run(default_tag: tag) do
        sleep 0.1 # run event loop
        d.feed(@time, { "container_id" => "1", "message" => "message 1" })
        d.feed(@time, { "container_id" => "1", "message" => "message 2" })
        # Fluent::Test.setup freezes Fluent::Engine.now, so advance it and
        # wait for the next tick of the timer to flush by timeout.
        Fluent::Engine.now = Fluent::EventTime.new(@time.sec + 3, @time.nsec)
        sleep 2
      end
      expected = [[tag, { "container_id" => "1", "message" => "message 1\nmessage 2" }]]
      assert_equal(expected, errored)
      assert(d.logs.any? {|line| line.include?("Timeout flush: #{tag}:default") })
    ensure
      Fluent::Engine.now = @time
    end

    test "shutdown flush with a tag and an identity of incompatible encodings" do
      d = create_driver(%[
        key message
        n_lines 3
        stream_identity_key container_id
      ])
      d.run(default_tag: "app.ログ") do
        sleep 0.1 # run event loop
        d.feed(@time, { "container_id" => "\xE3\x81\x82".b, "message" => "a" })
        d.feed("other", @time, { "container_id" => "1", "message" => "other" })
      end
      errored = d.error_events.map {|_tag, _time, record, error| [record["message"], error.class] }
      expected = [
        ["a", Fluent::Plugin::ConcatFilter::TimeoutError],
        ["other", Fluent::Plugin::ConcatFilter::TimeoutError],
      ]
      assert_equal(expected, errored)
      assert_equal([], d.filtered_records)
      assert(d.logs.none? {|line| line.include?("CompatibilityError") })
    end

    test "timeout flush with a tag and an identity of incompatible encodings" do
      d = create_driver(%[
        key message
        n_lines 3
        stream_identity_key container_id
        flush_interval 1s
      ])
      d.run(default_tag: "app.ログ") do
        sleep 0.1 # run event loop
        d.feed(@time, { "container_id" => "\xE3\x81\x82".b, "message" => "a" })
        d.feed(@time, { "container_id" => "\xE3\x81\x82".b, "message" => "b" })
        d.feed("other", @time, { "container_id" => "1", "message" => "other" })
        # Fluent::Test.setup freezes Fluent::Engine.now, so advance it and
        # wait for the next tick of the timer to flush by timeout.
        Fluent::Engine.now = Fluent::EventTime.new(@time.sec + 3, @time.nsec)
        sleep 2
      end
      errored = d.error_events.map {|_tag, _time, record, error| [record["message"], error.class] }
      expected = [
        ["a\nb", Fluent::Plugin::ConcatFilter::TimeoutError],
        ["other", Fluent::Plugin::ConcatFilter::TimeoutError],
      ]
      assert_equal(expected, errored)
      assert(d.logs.none? {|line| line.include?("failed to flush timeout buffer") })
    ensure
      Fluent::Engine.now = @time
    end

    test "stored stream identity does not change with the emitted record" do
      d = create_driver(%[
        key message
        n_lines 2
        stream_identity_key container_id
        flush_interval 1s
      ])
      state = nil
      d.run(default_tag: "app") do
        sleep 0.1 # run event loop
        d.feed(@time, { "container_id" => String.new("1"), "message" => "message 1" })
        d.feed(@time, { "container_id" => String.new("1"), "message" => "message 2" })
        d.filtered_records.first["container_id"] << "-changed"
        Fluent::Engine.now = Fluent::EventTime.new(@time.sec + 3, @time.nsec)
        sleep 2
        state = {
          buffer: d.instance.instance_variable_get(:@buffer).dup,
          timeout_map: d.instance.instance_variable_get(:@timeout_map).dup,
        }
      end
      assert_equal([{ "container_id" => "1-changed", "message" => "message 1\nmessage 2" }], d.filtered_records)
      assert_equal({}, state[:buffer])
      assert_equal({}, state[:timeout_map])
    ensure
      Fluent::Engine.now = @time
    end

    test "identity changed in place while its line is buffered" do
      d = create_driver(%[
        key message
        n_lines 2
        stream_identity_key container_id
      ])
      d.run(default_tag: "app") do
        sleep 0.1 # run event loop
        first = { "container_id" => String.new("1"), "message" => "message 1" }
        d.feed(@time, first)
        first["container_id"] << "-changed"
        d.feed(@time, { "container_id" => "1", "message" => "message 2" })
      end
      assert_equal(["message 1\nmessage 2"], d.filtered_records.map {|record| record["message"] })
    end

    test "no timeout" do
      messages = [
        { "container_id" => "1", "message" => "message 1" },
        { "container_id" => "1", "message" => "message 2" },
        { "container_id" => "1", "message" => "message 3" },
      ]
      filtered = filter(CONFIG + "flush_interval 30s", messages, wait: 3) do |d|
        errored = { "container_id" => "1", "message" => "message 1\nmessage 2\nmessage 3" }
        mock(d.instance.router).emit_error_event("test", anything, errored, anything).times(0)
      end
      expected = [
        { "container_id" => "1", "message" => "message 1\nmessage 2\nmessage 3" },
      ]
      assert_equal(expected, filtered)
    end
  end

  sub_test_case "regexp" do
    test "a new start does not add fields to the preceding event" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
      CONFIG
      messages = [
        { "message" => "start error", "trace_id" => "abc" },
        { "message" => "  at main.rb" },
        { "message" => "start info", "user" => "bob" },
        { "message" => "  done" },
        { "message" => "start next", "trace_id" => "xyz" },
      ]
      expected = [
        { "message" => "start error\n  at main.rb", "trace_id" => "abc" },
        { "message" => "start info\n  done", "user" => "bob" },
      ]
      assert_equal(expected, filter(config, messages))
    end

    test "a standalone line keeps its fields to itself" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        continuous_line_regexp /^ /
      CONFIG
      messages = [
        { "message" => "start", "trace_id" => "abc" },
        { "message" => "  detail" },
        { "message" => "standalone", "user" => "bob" },
      ]
      assert_equal([{ "message" => "start\n  detail", "trace_id" => "abc" },
                    messages.last], filter(config, messages))
    end

    test "a standalone line does not share its record with the input" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        continuous_line_regexp /^ /
      CONFIG
      messages = [
        { "message" => "standalone 1" },
        { "message" => "start" },
        { "message" => "standalone 2" },
      ]
      filtered = filter(config, messages)
      assert_equal(messages, filtered)
      filtered.each {|record| record.delete("message") }
      assert_equal(["standalone 1", "start", "standalone 2"], messages.map {|record| record["message"] })
    end

    test "an explicit end still contributes fields, with the first line taking precedence" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        multiline_end_regexp /^end/
      CONFIG
      messages = [
        { "message" => "start", "level" => "error" },
        { "message" => "end", "level" => "info", "duration" => 42 },
      ]
      expected = [{ "message" => "start\nend", "level" => "error", "duration" => 42 }]
      assert_equal(expected, filter(config, messages))
    end

    test "filter" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
      CONFIG
      messages = [
        { "host" => "example.com", "message" => "start" },
        { "host" => "example.com", "message" => "  message 1" },
        { "host" => "example.com", "message" => "  message 2" },
        { "host" => "example.com", "message" => "start" },
        { "host" => "example.com", "message" => "  message 3" },
        { "host" => "example.com", "message" => "  message 4" },
        { "host" => "example.com", "message" => "start" },
      ]
      expected = [
        { "host" => "example.com", "message" => "start\n  message 1\n  message 2" },
        { "host" => "example.com", "message" => "start\n  message 3\n  message 4" },
      ]
      filtered = filter(config, messages)
      assert_equal(expected, filtered)
    end

    test "stream identity" do
      config = <<-CONFIG
        key message
        stream_identity_key container_id
        multiline_start_regexp /^start/
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 1" },
        { "container_id" => "1", "message" => "  message 2" },
        { "container_id" => "2", "message" => "start" },
        { "container_id" => "2", "message" => "  message 3" },
        { "container_id" => "2", "message" => "  message 4" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "2", "message" => "  message 5" },
        { "container_id" => "2", "message" => "start" },
      ]
      expected = [
        { "container_id" => "1", "message" => "start\n  message 1\n  message 2" },
        { "container_id" => "2", "message" => "start\n  message 3\n  message 4\n  message 5" },
      ]
      filtered = filter(config, messages) do |d|
        errored1 = { "container_id" => "1", "message" => "start" }
        errored2 = { "container_id" => "2", "message" => "start" }
        router = d.instance.router
        mock(router).emit_error_event("test", anything, errored1, anything)
        mock(router).emit_error_event("test", anything, errored2, anything)
      end
      assert_equal(expected, filtered)
    end

    test "multiline_end_regexp" do
      config = <<-CONFIG
        key message
        stream_identity_key container_id
        multiline_start_regexp /^start/
        multiline_end_regexp /^end/
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "2", "message" => "start" },
        { "container_id" => "1", "message" => "  message 1" },
        { "container_id" => "2", "message" => "  message 3" },
        { "container_id" => "1", "message" => "  message 2" },
        { "container_id" => "2", "message" => "  message 4" },
        { "container_id" => "1", "message" => "end" },
        { "container_id" => "2", "message" => "end" },
      ]
      expected = [
        { "container_id" => "1", "message" => "start\n  message 1\n  message 2\nend" },
        { "container_id" => "2", "message" => "start\n  message 3\n  message 4\nend" },
      ]
      filtered = filter(config, messages)
      assert_equal(expected, filtered)
    end

    test "multiline with single line logs" do
      config = <<-CONFIG
        key message
        stream_identity_key container_id
        multiline_start_regexp /^start/
        multiline_end_regexp /^end/
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "single1" },
        { "container_id" => "2", "message" => "single2" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "2", "message" => "start" },
        { "container_id" => "1", "message" => "  message 1" },
        { "container_id" => "2", "message" => "  message 3" },
        { "container_id" => "1", "message" => "  message 2" },
        { "container_id" => "2", "message" => "  message 4" },
        { "container_id" => "1", "message" => "end" },
        { "container_id" => "2", "message" => "end" },
        { "container_id" => "1", "message" => "single3" },
        { "container_id" => "2", "message" => "single4" },
      ]
      expected = [
        { "container_id" => "1", "message" => "single1" },
        { "container_id" => "2", "message" => "single2" },
        { "container_id" => "1", "message" => "start\n  message 1\n  message 2\nend" },
        { "container_id" => "2", "message" => "start\n  message 3\n  message 4\nend" },
        { "container_id" => "1", "message" => "single3" },
        { "container_id" => "2", "message" => "single4" },
      ]
      filtered = filter(config, messages)
      assert_equal(expected, filtered)
    end

    test "multiline_start_regexp and multiline_end_regexp" do
      config = <<-CONFIG
        key message
        stream_identity_key container_id
        multiline_start_regexp /^start/
        multiline_end_regexp /end$/
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start message end" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => " message1" },
        { "container_id" => "1", "message" => " message2" },
        { "container_id" => "1", "message" => "end" },
      ]
      expected = [
        { "container_id" => "1", "message" => "start message end" },
        { "container_id" => "1", "message" => "start\n message1\n message2\nend" },
      ]
      filtered = filter(config, messages)
      assert_equal(expected, filtered)
    end

    test "multiline_end_regexp only" do
      config = <<-CONFIG
        key message
        stream_identity_key container_id
        multiline_end_regexp /\\n$/
      CONFIG
      messages = [
          { "host" => "example.com", "message" => "{\"key1\": \"value1\",\"key2\": \"value2\"}\n" },
          { "host" => "example.com", "message" => "{\"key3\": \"value3\",\"key4\": \"value4\"," },
          { "host" => "example.com", "message" => "\"key5\": \"value5\",\"key6\": \"value6\"," },
          { "host" => "example.com", "message" => "\"key7\": \"value7\",\"key8\": \"value8\"}\n" },
          { "host" => "example.com", "message" => "{\"key9\": \"value9\",\"key0\": \"value0\"," },
          { "host" => "example.com", "message" => "\"key1\": \"value1\",\"key2\": \"value2\"}\n" },
      ]
      expected = [
          { "host" => "example.com","message" => "{\"key1\": \"value1\",\"key2\": \"value2\"}\n" },
          { "host" => "example.com","message" => "{\"key3\": \"value3\",\"key4\": \"value4\",\n\"key5\": \"value5\",\"key6\": \"value6\",\n\"key7\": \"value7\",\"key8\": \"value8\"}\n" },
          { "host" => "example.com","message" => "{\"key9\": \"value9\",\"key0\": \"value0\",\n\"key1\": \"value1\",\"key2\": \"value2\"}\n" },
      ]
      filtered = filter(config, messages)
      assert_equal(expected, filtered)
    end

    # https://github.com/okkez/fluent-plugin-concat/issues/14
    test "multiline_start_regexp and multiline_end_regexp #14" do
      config = <<-CONFIG
        key message
        stream_identity_key container_id
        multiline_start_regexp /^start/
        multiline_end_regexp /end$/
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start message1 end" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => " message3" },
        { "container_id" => "1", "message" => "start message2 end" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => " message4" },
        { "container_id" => "1", "message" => "end" },
      ]
      expected = [
        { "container_id" => "1", "message" => "start message1 end" },
        { "container_id" => "1", "message" => "start\n message3" },
        { "container_id" => "1", "message" => "start message2 end" },
        { "container_id" => "1", "message" => "start\n message4\nend" },
      ]
      filtered = filter(config, messages)
      assert_equal(expected, filtered)
    end

    test "timeout" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        flush_interval 1s
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 1" },
        { "container_id" => "1", "message" => "  message 2" },
      ]
      filtered = filter(config, messages, wait: 3) do |d|
        errored = { "container_id" => "1", "message" => "start\n  message 1\n  message 2" }
        mock(d.instance.router).emit_error_event("test", anything, errored, anything)
      end
      assert_equal([], filtered)
    end

    test "continuous_line_regexp" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        continuous_line_regexp /^ /
        flush_interval 1s
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 1" },
        { "container_id" => "1", "message" => "  message 2" },
        { "container_id" => "1", "message" => "single line message 1" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 3" },
        { "container_id" => "1", "message" => "  message 4" },
        { "container_id" => "1", "message" => "single line message 2" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n  message 1\n  message 2" },
        { "container_id" => "1", "message" => "single line message 1" },
        { "container_id" => "1", "message" => "start\n  message 3\n  message 4" },
        { "container_id" => "1", "message" => "single line message 2" },
      ]
      assert_equal(expected, filtered)
    end

    test "missing keys" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        continuous_line_regexp /^ /
        flush_interval 1s
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 1" },
        { "container_id" => "1", "message" => "  message 2" },
        { "container_id" => "1", "message" => "single line message 1" },
        { "container_id" => "2", "nomessage" => "This is not message" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 3" },
        { "container_id" => "1", "message" => "  message 4" },
        { "container_id" => "1", "message" => "single line message 2" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n  message 1\n  message 2" },
        { "container_id" => "1", "message" => "single line message 1" },
        { "container_id" => "2", "nomessage" => "This is not message" },
        { "container_id" => "1", "message" => "start\n  message 3\n  message 4" },
        { "container_id" => "1", "message" => "single line message 2" },
      ]
      assert_equal(expected, filtered)
    end

    test "value is nil" do
      config = <<-CONFIG
        key message
        stream_identity_key container_id
        multiline_start_regexp /^start/
        continuous_line_regexp /^ /
        flush_interval 1s
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 1" },
        { "container_id" => "1", "message" => "  message 2" },
        { "container_id" => "1", "message" => nil },
        { "container_id" => "1", "message" => "single line message 1" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 3" },
        { "container_id" => "1", "message" => "  message 4" },
        { "container_id" => "1", "message" => "single line message 2" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n  message 1\n  message 2" },
        { "container_id" => "1", "message" => nil },
        { "container_id" => "1", "message" => "single line message 1" },
        { "container_id" => "1", "message" => "start\n  message 3\n  message 4" },
        { "container_id" => "1", "message" => "single line message 2" },
      ]
      assert_equal(expected, filtered)
    end
  end

  sub_test_case "partial_key" do
    test "filter with docker style events" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 1", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 2", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 3", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 4", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1\n message 2\nend" },
        { "container_id" => "1", "message" => "start\n message 3\n message 4\nend" },
      ]
      assert_equal(expected, filtered)
    end

    test "filter with docker style events keep partial_key" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key true
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 1", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 2", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 3", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 4", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1\n message 2\nend", "partial_message" => "false" },
        { "container_id" => "1", "message" => "start\n message 3\n message 4\nend", "partial_message" => "false" },
      ]
      assert_equal(expected, filtered)
    end

    test "filter with docker style events keep partial_key includes single line event" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key true
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 1", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 2", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
        { "container_id" => "1", "message" => "single line" },
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 3", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 4", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1\n message 2\nend", "partial_message" => "false" },
        { "container_id" => "1", "message" => "single line" },
        { "container_id" => "1", "message" => "start\n message 3\n message 4\nend", "partial_message" => "false" },
      ]
      assert_equal(expected, filtered)
    end

    test "filter with containerd/cri style events" do
      config = <<-CONFIG
        key message
        partial_key flag
        partial_value P
      CONFIG
      # These messages are parsed by a parser plugin before this plugin will process messages
      messages = [
        { "container_id" => "1", "message" => "start", "flag" => "P" },
        { "container_id" => "1", "message" => " message 1", "flag" => "P" },
        { "container_id" => "1", "message" => " message 2", "flag" => "P" },
        { "container_id" => "1", "message" => "end", "flag" => "F" },
        { "container_id" => "1", "message" => "start", "flag" => "P" },
        { "container_id" => "1", "message" => " message 3", "flag" => "P" },
        { "container_id" => "1", "message" => " message 4", "flag" => "P" },
        { "container_id" => "1", "message" => "end", "flag" => "F" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1\n message 2\nend" },
        { "container_id" => "1", "message" => "start\n message 3\n message 4\nend" },
      ]
      assert_equal(expected, filtered)
    end
  end

  sub_test_case "partial meta (for Docker 19.03 or later)" do
    data("docker-fluentd format" => ["docker-fluentd",
                                     "partial_message", "partial_id",
                                     "partial_ordinal", "partial_last"],
         "docker-journald format" => ["docker-journald",
                                      "CONTAINER_PARTIAL_MESSAGE", "CONTAINER_PARTIAL_ID",
                                      "CONTAINER_PARTIAL_ORDINAL", "CONTAINER_PARTIAL_LAST"],
         "docker-journald-lowercase format" => ["docker-journald-lowercase",
                                                "container_partial_message", "container_partial_id",
                                                "container_partial_ordinal", "container_partial_last"],
        )
    test "partial messages only" do |data|
      partial_metadata_format, partial_message_key, partial_id_key, partial_ordinal_key, partial_last_key = data
      config = <<-CONFIG
        key message
        use_partial_metadata true
        partial_metadata_format #{partial_metadata_format}
      CONFIG
      messages = [
        {
          "container_id" => "1",
          "message" => "start",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "1",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 1",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "2",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 2",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "3",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => "end",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "4",
          partial_last_key => "true"
        },
        {
          "container_id" => "1",
          "message" => "start",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "1",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 3",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "2",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 4",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "3",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => "end",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "4",
          partial_last_key => "true"
        },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1\n message 2\nend" },
        { "container_id" => "1", "message" => "start\n message 3\n message 4\nend" },
      ]
      assert_equal(expected, filtered)
    end

    data("docker-fluentd format" => ["docker-fluentd",
                                     "partial_message", "partial_id",
                                     "partial_ordinal", "partial_last"],
         "docker-journald format" => ["docker-journald",
                                      "CONTAINER_PARTIAL_MESSAGE", "CONTAINER_PARTIAL_ID",
                                      "CONTAINER_PARTIAL_ORDINAL", "CONTAINER_PARTIAL_LAST"],
         "docker-journald-lowercase format" => ["docker-journald-lowercase",
                                                "container_partial_message", "container_partial_id",
                                                "container_partial_ordinal", "container_partial_last"],
        )
    test "mixed" do |data|
      partial_metadata_format, partial_message_key, partial_id_key, partial_ordinal_key, partial_last_key = data
      config = <<-CONFIG
        key message
        use_partial_metadata true
        partial_metadata_format #{partial_metadata_format}
      CONFIG
      messages = [
        {
          "container_id" => "1",
          "message" => "start",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "1",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 1",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "2",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 2",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "3",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => "end",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "4",
          partial_last_key => "true"
        },
        { "container_id" => "1", "message" => "single line" },
        {
          "container_id" => "1",
          "message" => "start",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "1",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 3",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "2",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 4",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "3",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => "end",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "4",
          partial_last_key => "true"
        },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1\n message 2\nend" },
        { "container_id" => "1", "message" => "single line" },
        { "container_id" => "1", "message" => "start\n message 3\n message 4\nend" },
      ]
      assert_equal(expected, filtered)
    end

    data("docker-fluentd format" => ["docker-fluentd",
                                     "partial_message", "partial_id",
                                     "partial_ordinal", "partial_last"],
         "docker-journald format" => ["docker-journald",
                                      "CONTAINER_PARTIAL_MESSAGE", "CONTAINER_PARTIAL_ID",
                                      "CONTAINER_PARTIAL_ORDINAL", "CONTAINER_PARTIAL_LAST"],
         "docker-journald-lowercase format" => ["docker-journald-lowercase",
                                                "container_partial_message", "container_partial_id",
                                                "container_partial_ordinal", "container_partial_last"],
        )
    test "unsorted" do |data|
      partial_metadata_format, partial_message_key, partial_id_key, partial_ordinal_key, partial_last_key = data
      config = <<-CONFIG
        key message
        use_partial_metadata true
        partial_metadata_format #{partial_metadata_format}
      CONFIG
      messages = [
        {
          "container_id" => "1",
          "message" => "start",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "1",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 2",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "3",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 1",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "2",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => "end",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "4",
          partial_last_key => "true"
        },
        { "container_id" => "1", "message" => "single line" },
        {
          "container_id" => "1",
          "message" => "start",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "1",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 4",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "3",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => " message 3",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "2",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => "end",
          partial_message_key => "true",
          partial_id_key => "partial2",
          partial_ordinal_key => "4",
          partial_last_key => "true"
        },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1\n message 2\nend" },
        { "container_id" => "1", "message" => "single line" },
        { "container_id" => "1", "message" => "start\n message 3\n message 4\nend" },
      ]
      assert_equal(expected, filtered)
    end

    data("docker-fluentd format" => ["docker-fluentd",
                                     "partial_message", "partial_id",
                                     "partial_ordinal", "partial_last"],
         "docker-journald format" => ["docker-journald",
                                      "CONTAINER_PARTIAL_MESSAGE", "CONTAINER_PARTIAL_ID",
                                      "CONTAINER_PARTIAL_ORDINAL", "CONTAINER_PARTIAL_LAST"],
         "docker-journald-lowercase format" => ["docker-journald-lowercase",
                                                "container_partial_message", "container_partial_id",
                                                "container_partial_ordinal", "container_partial_last"],
        )
    test "unsorted, flushed at shutdown" do |data|
      partial_metadata_format, partial_message_key, partial_id_key, partial_ordinal_key, partial_last_key = data
      config = <<-CONFIG
        key message
        use_partial_metadata true
        partial_metadata_format #{partial_metadata_format}
      CONFIG
      messages = [
        {
          "container_id" => "1",
          "message" => "second",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "2",
          partial_last_key => "false"
        },
        {
          "container_id" => "1",
          "message" => "first",
          partial_message_key => "true",
          partial_id_key => "partial1",
          partial_ordinal_key => "1",
          partial_last_key => "false"
        },
      ]
      # The last part never arrives, so the parts are flushed when the filter shuts down.
      d = create_driver(config)
      d.run(default_tag: "test") do
        sleep 0.1 # run event loop
        messages.each do |message|
          d.feed(@time, message)
        end
      end
      assert_equal([], d.filtered_records)
      assert_equal(["first\nsecond"], d.error_events.map {|_tag, _time, record, _error| record["message"] })
    end

    test "unconvertible ordinal, every stream is still flushed at shutdown" do
      config = <<-CONFIG
        key message
        use_partial_metadata true
      CONFIG
      messages = [
        {
          "message" => "bad",
          "partial_message" => "true",
          "partial_id" => "p1",
          "partial_ordinal" => true,
          "partial_last" => "false"
        },
        {
          "message" => "good",
          "partial_message" => "true",
          "partial_id" => "p2",
          "partial_ordinal" => "1",
          "partial_last" => "false"
        },
      ]
      d = create_driver(config)
      d.run(default_tag: "test") do
        sleep 0.1 # run event loop
        messages.each do |message|
          d.feed(@time, message)
        end
      end
      assert_equal([], d.filtered_records)
      assert_equal(["bad", "good"],
                   d.error_events.map {|_tag, _time, record, _error| record["message"] }.sort)
    end

    test "stream_identity_key, identity and partial_id joining to the same string are different streams" do
      config = <<-CONFIG
        key message
        use_partial_metadata true
        stream_identity_key container_name
      CONFIG
      messages = [
        {"container_name" => "web1", "partial_message" => "true", "partial_id" => "23",
         "partial_ordinal" => "1", "partial_last" => "false", "message" => "A1"},
        {"container_name" => "web12", "partial_message" => "true", "partial_id" => "3",
         "partial_ordinal" => "1", "partial_last" => "false", "message" => "B1"},
        {"container_name" => "web1", "partial_message" => "true", "partial_id" => "23",
         "partial_ordinal" => "2", "partial_last" => "true", "message" => "A2"},
      ]
      d = create_driver(config)
      d.run(default_tag: "test") do
        sleep 0.1 # run event loop
        messages.each do |message|
          d.feed(@time, message)
        end
      end
      assert_equal([{"container_name" => "web1", "message" => "A1\nA2"}], d.filtered_records)
      assert_equal(["B1"], d.error_events.map {|_tag, _time, record, _error| record["message"] })
    end
  end

  sub_test_case "use first timestamp" do
    test "use_first_timestamp true" do
      messages = [
        [@time, { "host" => "example.com", "message" => "message 1" }],
        [@time + 1, { "host" => "example.com", "message" => "message 2" }],
        [@time + 2, { "host" => "example.com", "message" => "message 3" }],
      ]
      expected = [
        [@time, { "host" => "example.com", "message" => "message 1\nmessage 2\nmessage 3" }]
      ]
      conf = CONFIG + "use_first_timestamp true"
      filtered = filter_with_time(conf, messages)
      assert_equal(expected, filtered)
    end

    test "use_first_timestamp false" do
      messages = [
        [@time, { "host" => "example.com", "message" => "message 1" }],
        [@time + 1, { "host" => "example.com", "message" => "message 2" }],
        [@time + 2, { "host" => "example.com", "message" => "message 3" }],
      ]
      expected = [
        [@time + 2, { "host" => "example.com", "message" => "message 1\nmessage 2\nmessage 3" }]
      ]
      conf = CONFIG + "use_first_timestamp false"
      filtered = filter_with_time(conf, messages)
      assert_equal(expected, filtered)
    end

    test "timeout" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        flush_interval 1s
        use_first_timestamp true
      CONFIG
      messages = [
        [@time, { "container_id" => "1", "message" => "start" }],
        [@time, { "container_id" => "1", "message" => "  message 1" }],
        [@time, { "container_id" => "1", "message" => "  message 2" }],
        [@time, { "container_id" => "1", "message" => "start" }],
        [@time + 1, { "container_id" => "1", "message" => "  message 3" }],
        [@time + 2, { "container_id" => "1", "message" => "  message 4" }],
      ]
      filtered = filter_with_time(config, messages, wait: 3) do |d|
        errored = { "container_id" => "1", "message" => "start\n  message 3\n  message 4" }
        mock(d.instance.router).emit_error_event("test", @time, errored, anything)
      end
      expected = [
        [@time, { "container_id" => "1", "message" => "start\n  message 1\n  message 2" }]
      ]
      assert_equal(expected, filtered)
    end

    test "a standalone line after a multiline keeps its own timestamp" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        continuous_line_regexp /^ /
        use_first_timestamp true
      CONFIG
      messages = [
        [@time, { "container_id" => "1", "message" => "start" }],
        [@time + 1, { "container_id" => "1", "message" => "  message 1" }],
        [@time + 2, { "container_id" => "1", "message" => "single line message" }],
      ]
      expected = [
        [@time, { "container_id" => "1", "message" => "start\n  message 1" }],
        [@time + 2, { "container_id" => "1", "message" => "single line message" }],
      ]
      filtered = filter_with_time(config, messages)
      assert_equal(expected, filtered)
    end

    test "disable timeout" do
      config = <<-CONFIG
        key message
        multiline_start_regexp /^start/
        flush_interval 0s
        use_first_timestamp true
      CONFIG
      messages = [
        [@time, { "container_id" => "1", "message" => "start" }],
        [@time, { "container_id" => "1", "message" => "  message 1" }],
        [@time, { "container_id" => "1", "message" => "  message 2" }],
        [@time, { "container_id" => "1", "message" => "start" }],
      ]
      filtered = filter_with_time(config, messages, wait: 3) do |d|
        mock(d.instance).flush_timeout_buffer.at_most(0)
        errored = { "container_id" => "1", "message" => "start" }
        mock(d.instance.router).emit_error_event("test", @time, errored, anything)
      end
      expected = [
        [@time, { "container_id" => "1", "message" => "start\n  message 1\n  message 2" }]
      ]
      assert_equal(expected, filtered)
    end
  end

  sub_test_case "CRI-O format log" do
    test "filter with CRI-O style events" do
      config = <<-CONFIG
        key message
        use_partial_cri_logtag true
        partial_cri_logtag_key logtag
      CONFIG
      messages = [
        {"stream" => "stdout", "logtag" => "F", "message" => "The content of the log entry 1"},
        {"stream" => "stdout", "logtag" => "P", "message" => "First line of log entry 2"},
        {"stream" => "stdout", "logtag" => "P", "message" => "Second line of the log entry 2"},
        {"stream" => "stderr", "logtag" => "F", "message" => "Last line of the log entry 2"},
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        {"message" => "The content of the log entry 1"},
        {"message" => "First line of log entry 2\nSecond line of the log entry 2\nLast line of the log entry 2"}]
      assert_equal(expected, filtered)
    end

    test "record without the logtag key is passed through" do
      config = <<-CONFIG
        key message
        use_partial_cri_logtag true
        partial_cri_logtag_key logtag
      CONFIG
      messages = [
        {"message" => "plain line"},
        {"stream" => "stdout", "logtag" => "F", "message" => "cri line"},
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        {"message" => "plain line"},
        {"message" => "cri line"}]
      assert_equal(expected, filtered)
    end
  end

  sub_test_case "partial fields of a forced flush" do
    data("partial_key" => [%[
           partial_key partial_message
           partial_value true
         ], { "partial_message" => "true" }, { "partial_message" => "true" }, {}],
         "partial_key with keep_partial_key" => [%[
           partial_key partial_message
           partial_value true
           keep_partial_key true
         ], { "partial_message" => "true" }, { "partial_message" => "true" }, { "partial_message" => "true" }],
         "partial metadata" => [%[
           use_partial_metadata true
         ], { "partial_message" => "true", "partial_id" => "p1", "partial_ordinal" => "1", "partial_last" => "false" },
            { "partial_message" => "true", "partial_id" => "p1", "partial_ordinal" => "2", "partial_last" => "false" }, {}],
         "partial metadata with keep_partial_metadata" => [%[
           use_partial_metadata true
           keep_partial_metadata true
         ], { "partial_message" => "true", "partial_id" => "p1", "partial_ordinal" => "1", "partial_last" => "false" },
            { "partial_message" => "true", "partial_id" => "p1", "partial_ordinal" => "2", "partial_last" => "false" },
            { "partial_message" => "true", "partial_id" => "p1", "partial_ordinal" => "1", "partial_last" => "false" }],
         "CRI" => [%[
           use_partial_cri_logtag true
           partial_cri_logtag_key logtag
         ], { "stream" => "stdout", "logtag" => "P" }, { "stream" => "stdout", "logtag" => "P" }, {}],
         "CRI with keep_partial_key" => [%[
           use_partial_cri_logtag true
           partial_cri_logtag_key logtag
           keep_partial_key true
         ], { "stream" => "stdout", "logtag" => "P" }, { "stream" => "stdout", "logtag" => "P" }, { "logtag" => "P" }])
    test "shutdown flush removes them like a normal flush" do |(conf, first_fields, second_fields, kept_fields)|
      d = create_driver("key message\n" + conf)
      d.run(default_tag: "test") do
        sleep 0.1 # run event loop
        d.feed(@time, { "container_id" => "1", "message" => "first" }.merge(first_fields))
        d.feed(@time, { "container_id" => "1", "message" => "second" }.merge(second_fields))
      end
      expected = [{ "container_id" => "1", "message" => "first\nsecond" }.merge(kept_fields)]
      assert_equal(expected, d.error_events.map {|_tag, _time, record, _error| record })
    end

    test "timeout flush removes them like a normal flush" do
      d = create_driver(%[
        key message
        use_partial_cri_logtag true
        partial_cri_logtag_key logtag
        flush_interval 2s
      ])
      errored = []
      stub(d.instance.router).emit_error_event do |_tag, _time, record, _error|
        errored << record
      end
      d.run(default_tag: "test") do
        sleep 0.1 # run event loop
        d.feed(@time, { "stream" => "stdout", "logtag" => "P", "message" => "first" })
        d.feed(@time, { "stream" => "stdout", "logtag" => "P", "message" => "second" })
        # Fluent::Test.setup freezes Fluent::Engine.now, so advance it and
        # wait for the next tick of the timer to flush by timeout.
        Fluent::Engine.now = Fluent::EventTime.new(@time.sec + 3, @time.nsec)
        sleep 2
      end
      assert_equal([{ "message" => "first\nsecond" }], errored)
      assert(d.logs.any? {|line| line.include?("Timeout flush: test:default") })
    ensure
      Fluent::Engine.now = @time
    end
  end

  sub_test_case "raise exception in on_timer" do
    # See also https://github.com/fluent/fluentd/issues/1946
    test "failed to flush timeout buffer" do
      config = <<-CONFIG
        key message
        flush_interval 1s
        multiline_start_regexp /^start/
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 1" },
        { "container_id" => "1", "message" => "  message 2" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => "  message 3" },
        { "container_id" => "1", "message" => "  message 4" },
        { "container_id" => "1", "message" => "start" },
      ]
      logs = nil
      filtered = filter(config, messages, wait: 3) do |d|
        mock(d.instance).flush_timeout_buffer.times(3) { raise StandardError, "timeout" }
        logs = d.logs
      end
      expected = [
        { "container_id" => "1", "message" => "start\n  message 1\n  message 2" },
        { "container_id" => "1", "message" => "start\n  message 3\n  message 4" }
      ]
      expected_logs = [
        "[error]: failed to flush timeout buffer error_class=StandardError error=\"timeout\"",
        "[error]: failed to flush timeout buffer error_class=StandardError error=\"timeout\"",
        "[error]: failed to flush timeout buffer error_class=StandardError error=\"timeout\"",
        "[info]: Flush remaining buffer: test:default"
      ]
      log_messages = logs.map do |line|
        line.chomp.gsub(/.+? (\[(?:error|info)\].+)/) {|m| $1 }
      end
      assert_equal(expected_logs, log_messages)
      assert_equal(expected, filtered)
    end
  end

  sub_test_case "timeout flush racing with an incoming event" do
    teardown do
      Fluent::Engine.now = @time
    end

    test "the timer waits for the event that is being buffered" do
      d = create_driver(CONFIG + "flush_interval 2")
      plugin = d.instance
      errored = []
      stub(plugin.router).emit_error_event do |_tag, _time, record, _error|
        errored << record["message"]
      end
      feed = lambda do |message|
        es = Fluent::MultiEventStream.new
        es.add(@time, { "message" => message })
        plugin.filter_stream("test", es).map {|_time, record| record["message"] }
      end
      feed.call("first")
      feed.call("second")

      # Pause the input thread after the stream timestamp is updated and
      # before the event is added to the buffer.
      paused = Queue.new
      resume = Queue.new
      plugin.singleton_class.prepend(Module.new do
        define_method(:process_line) do |*args|
          if Thread.current[:pause]
            paused << true
            resume.pop
          end
          super(*args)
        end
      end)
      input = Thread.new do
        Thread.current[:pause] = true
        feed.call("third")
      end
      paused.pop

      # The stream is now older than flush_interval for the timer.
      Fluent::Engine.now = Fluent::EventTime.new(@time.sec + 3, @time.nsec)
      timer = Thread.new { plugin.send(:on_timer) }
      Thread.pass until timer.stop? || !timer.alive?
      resume << true

      assert_equal(["first\nsecond\nthird"], input.value)
      timer.join
      assert_equal([], errored)
      assert(d.logs.none? {|line| line.include?("failed to flush timeout buffer") })
      assert_equal({}, plugin.instance_variable_get(:@buffer))
      assert_equal({}, plugin.instance_variable_get(:@timeout_map))
    end
  end

  sub_test_case "stale stream state cleanup" do
    def partial_messages(partial_id)
      [
        {
          "container_id" => "1",
          "message" => "start",
          "partial_message" => "true",
          "partial_id" => partial_id,
          "partial_ordinal" => "1",
          "partial_last" => "false"
        },
        {
          "container_id" => "1",
          "message" => "end",
          "partial_message" => "true",
          "partial_id" => partial_id,
          "partial_ordinal" => "2",
          "partial_last" => "true"
        },
      ]
    end

    def teardown
      Fluent::Engine.now = @time
    end

    # Fluent::Test.setup freezes Fluent::Engine.now, so real sleeps never
    # make streams expire. Advance the frozen clock instead and wait for the
    # next tick of the periodic timer (1s interval) to run
    # flush_timeout_buffer with the advanced clock.
    def advance_clock_and_snapshot_state(d, seconds)
      Fluent::Engine.now = Fluent::EventTime.new(@time.sec + seconds, @time.nsec)
      sleep 2
      d.instance.instance_variable_get(:@timeout_map_mutex).synchronize do
        {
          buffer: d.instance.instance_variable_get(:@buffer).dup,
          buffer_size: d.instance.instance_variable_get(:@buffer_size).dup,
          timeout_map: d.instance.instance_variable_get(:@timeout_map).dup,
        }
      end
    end

    def run_and_snapshot_state(config, messages, advance:)
      d = create_driver(config)
      state = nil
      d.run(default_tag: "test") do
        sleep 0.1 # run event loop
        messages.each do |message|
          d.feed(@time, message)
        end
        state = advance_clock_and_snapshot_state(d, advance)
      end
      [d, state]
    end

    test "purges state for streams which completed normally" do
      config = <<-CONFIG
        key message
        use_partial_metadata true
        flush_interval 1s
      CONFIG
      messages = partial_messages("partial1") + partial_messages("partial2")
      d, state = run_and_snapshot_state(config, messages, advance: 2)
      expected = [
        { "container_id" => "1", "message" => "start\nend" },
        { "container_id" => "1", "message" => "start\nend" },
      ]
      assert_equal(expected, d.filtered_records)
      assert_equal({}, state[:buffer])
      assert_equal({}, state[:buffer_size])
      assert_equal({}, state[:timeout_map])
    end

    test "purges state for streams flushed by timeout" do
      config = <<-CONFIG
        key message
        use_partial_metadata true
        flush_interval 1s
      CONFIG
      messages = [partial_messages("partial1").first]
      d, state = run_and_snapshot_state(config, messages, advance: 2)
      assert(d.logs.any? {|line| line.include?("Timeout flush: test:partial1") })
      assert_equal({}, state[:buffer])
      assert_equal({}, state[:buffer_size])
      assert_equal({}, state[:timeout_map])
    end

    test "purges state for streams which completed normally with flush_interval 0" do
      config = <<-CONFIG
        key message
        use_partial_metadata true
        flush_interval 0
      CONFIG
      messages = partial_messages("partial1") + partial_messages("partial2") + [partial_messages("partial3").first]
      d, state = run_and_snapshot_state(config, messages, advance: 2)
      expected = [
        { "container_id" => "1", "message" => "start\nend" },
        { "container_id" => "1", "message" => "start\nend" },
      ]
      assert_equal(expected, d.filtered_records)
      assert_equal([["test", "partial3"]], state[:buffer].keys)
      assert_equal([["test", "partial3"]], state[:timeout_map].keys)
      assert_equal([], state[:buffer_size].keys - [["test", "partial3"]])
    end

    test "keeps state for in-flight streams within flush_interval" do
      config = <<-CONFIG
        key message
        use_partial_metadata true
        flush_interval 30s
      CONFIG
      messages = [partial_messages("partial1").first]
      d, state = run_and_snapshot_state(config, messages, advance: 2)
      assert_equal([["test", "partial1"]], state[:buffer].keys)
      assert_equal(1, state[:buffer][["test", "partial1"]].size)
      assert_equal([["test", "partial1"]], state[:timeout_map].keys)
    end

    test "unconvertible ordinal does not stop the timeout flush of other streams" do
      config = <<-CONFIG
        key message
        use_partial_metadata true
        flush_interval 1s
      CONFIG
      messages = [
        {
          "message" => "complete",
          "partial_message" => "true",
          "partial_id" => "done",
          "partial_ordinal" => "1",
          "partial_last" => "true"
        },
        {
          "message" => "bad",
          "partial_message" => "true",
          "partial_id" => "bad",
          "partial_ordinal" => true,
          "partial_last" => "false"
        },
        {
          "message" => "good",
          "partial_message" => "true",
          "partial_id" => "good",
          "partial_ordinal" => "1",
          "partial_last" => "false"
        },
      ]
      d, state = run_and_snapshot_state(config, messages, advance: 2)
      assert_equal([{ "message" => "complete" }], d.filtered_records)
      assert_equal(["bad", "good"],
                   d.error_events.map {|_tag, _time, record, _error| record["message"] }.sort)
      assert(d.logs.none? {|line| line.include?("failed to flush timeout buffer") })
      assert_equal({}, state[:buffer])
      assert_equal({}, state[:buffer_size])
      assert_equal({}, state[:timeout_map])
    end
  end

  sub_test_case "shutdown flush while another plugin emits" do
    # Runs the filter with the real root agent and labels. Stream A has one
    # line buffered and was seen before stream B. The shutdown flush of A
    # waits while another thread emits the lines of B into the same label,
    # like another plugin of the label emitting while it shuts down.
    def run_shutdown_flush(conf, seed, during_flush)
      Fluent::Engine.configure(Fluent::Config.parse(conf, "(test)", ".", true))
      agent = Fluent::Engine.root_agent
      agent.start
      label = agent.find_label("@X")
      router = label.event_router
      errors = []
      router.define_singleton_method(:emit_error_event) do |_tag, _time, record, e|
        errors << [record["message"], e.class]
      end
      emit_lines = lambda do |records|
        records.each {|record| router.emit("app.log", Fluent::Engine.now, record) }
      end
      emitter = nil
      filter = label.filters.first
      filter.singleton_class.prepend(Module.new do
        define_method(:handle_timeout_error) do |*args|
          if args[2]["cid"] == "A"
            emitter = Thread.new { emit_lines.call(during_flush) }
            # Bounded, so a flush that blocks the emitter does not hang here.
            emitter.join(5)
          end
          super(*args)
        end
      end)
      emit_lines.call(seed)
      output = label.outputs.first
      output.messages.clear
      agent.shutdown
      emitter&.join
      [output.messages, errors]
    end

    def stream_config
      <<~CONFIG
        <label @X>
          <filter app.**>
            @type concat
            key message
            n_lines 2
            stream_identity_key cid
            flush_interval 0
          </filter>
          <match app.**>
            @type concat_test_capture
          </match>
        </label>
      CONFIG
    end

    def lines(stream, *messages)
      messages.map {|message| { "cid" => stream, "message" => message } }
    end

    timeout_error = Fluent::Plugin::ConcatFilter::TimeoutError
    data("completed stream gets a new record",
         [%w[b1 b2], %w[b3 b4], ["b3\nb4"], [["a1", timeout_error]]])
    data("completed stream gets a new buffered line",
         [%w[b1 b2], %w[b3], [], [["a1", timeout_error], ["b3", timeout_error]]])
    data("buffered stream is completed",
         [%w[b1], %w[b2], ["b1\nb2"], [["a1", timeout_error]]])
    test "keeps the records emitted during the flush" do |(seed, during_flush, expected_output, expected_errors)|
      output, errors = run_shutdown_flush(stream_config, lines("A", "a1") + lines("B", *seed), lines("B", *during_flush))
      assert_equal(expected_output, output)
      assert_equal(expected_errors, errors)
    end

    test "timeout_label pointing back to the label of the filter" do
      config = <<~CONFIG
        <label @X>
          <filter app.**>
            @type concat
            key message
            n_lines 2
            flush_interval 0
            timeout_label @X
          </filter>
          <match app.**>
            @type concat_test_capture
          </match>
        </label>
      CONFIG
      output, errors = run_shutdown_flush(config, [{ "message" => "a1" }], [])
      assert_equal(["a1\na1"], output)
      assert_equal([], errors)
    end

    # Like run_shutdown_flush, but another thread can emit lines at more
    # points. The keys of hooks are [:before, cid] and [:after, cid] for the
    # shutdown flush of the stream cid, and [:error, cid] for an error event
    # of that stream. Returns the messages of every capture output.
    def run_shutdown_flush_with_hooks(conf, seed, hooks)
      Fluent::Engine.configure(Fluent::Config.parse(conf, "(test)", ".", true))
      agent = Fluent::Engine.root_agent
      agent.start
      label = agent.find_label("@X")
      router = label.event_router
      emit_from_another_thread = lambda do |records|
        return unless records
        emitter = Thread.new do
          records.each {|record| router.emit("app.log", Fluent::Engine.now, record) }
        end
        assert_not_nil(emitter.join(5), "the emitter thread did not finish")
      end
      errors = []
      router.define_singleton_method(:emit_error_event) do |_tag, _time, record, e|
        errors << [record["message"], e.class]
        emit_from_another_thread.call(hooks[[:error, record["cid"]]])
      end
      label.filters.first.singleton_class.prepend(Module.new do
        define_method(:handle_timeout_error) do |*args|
          emit_from_another_thread.call(hooks[[:before, args[2]["cid"]]])
          super(*args)
          emit_from_another_thread.call(hooks[[:after, args[2]["cid"]]])
        end
      end)
      seed.each {|record| router.emit("app.log", Fluent::Engine.now, record) }
      outputs = agent.labels.values.flat_map(&:outputs).grep(FilterConcatTestCaptureOutput)
      outputs.each {|output| output.messages.clear }
      agent.shutdown
      [outputs.flat_map(&:messages), errors]
    end

    test "a stream completed before the shutdown gets a line while the previous stream is flushed" do
      config = <<~CONFIG
        <label @X>
          <filter app.**>
            @type concat
            key message
            n_lines 2
            stream_identity_key cid
            flush_interval 0
            timeout_label @OUT
          </filter>
          <match app.**>
            @type concat_test_capture
          </match>
        </label>
        <label @OUT>
          <match **>
            @type concat_test_capture
          </match>
        </label>
      CONFIG
      seed = lines("A", "a1") + lines("B", "b1", "b2") + lines("C", "c1", "c2")
      hooks = { [:before, "A"] => lines("B", "b3"), [:before, "B"] => lines("C", "c3") }
      output, errors = run_shutdown_flush_with_hooks(config, seed, hooks)
      assert_equal(["a1", "b3", "c3"], output)
      assert_equal([], errors)
    end

    # A timeout record goes to @T, which maps the identity A to B and Z to C
    # and sends it back to @X. So the shutdown flush itself opens B and C.
    def feedback_config(n_lines)
      <<~CONFIG
        <label @X>
          <filter app.**>
            @type concat
            key message
            n_lines #{n_lines}
            stream_identity_key cid
            flush_interval 0
            timeout_label @T
          </filter>
          <match app.**>
            @type concat_test_capture
          </match>
        </label>
        <label @T>
          <filter **>
            @type record_transformer
            enable_ruby true
            <record>
              cid ${({"A" => "B", "Z" => "C"}).fetch(record["cid"], record["cid"])}
            </record>
          </filter>
          <match **>
            @type relabel
            @label @X
          </match>
        </label>
      CONFIG
    end

    test "a stream opened by the flush and completed by another thread is opened again by that thread" do
      hooks = { [:after, "A"] => lines("B", "b2", "b4") }
      output, errors = run_shutdown_flush_with_hooks(feedback_config(2), lines("A", "a1"), hooks)
      # b4 follows timeout_label, comes back to the buffered b4 and completes it.
      assert_equal(["a1\nb2", "b4\nb4"], output)
      assert_equal([], errors)
    end

    test "the flush opens a stream again after it was taken in the snapshot" do
      hooks = { [:before, "A"] => lines("B", "b2") }
      output, errors = run_shutdown_flush_with_hooks(feedback_config(2), lines("A", "a1") + lines("B", "b1"), hooks)
      assert_equal(["b1\nb2"], output)
      assert_equal([["a1", timeout_error_class]], errors)
    end

    data("another thread completes the stream", [2, ["z1\nc3"], [["a1", Fluent::Plugin::ConcatFilter::TimeoutError]]])
    data("another thread adds a line", [3, [], [["a1", Fluent::Plugin::ConcatFilter::TimeoutError], ["z1\nc3", Fluent::Plugin::ConcatFilter::TimeoutError]]])
    test "streams opened by the flush are read again at their turn" do |(n_lines, expected_output, expected_errors)|
      hooks = { [:error, "B"] => lines("C", "c3") }
      output, errors = run_shutdown_flush_with_hooks(feedback_config(n_lines), lines("A", "a1") + lines("Z", "z1"), hooks)
      assert_equal(expected_output, output)
      assert_equal(expected_errors, errors)
    end

    def timeout_error_class
      Fluent::Plugin::ConcatFilter::TimeoutError
    end

    # Each timeout record comes back with a new identity, so a loop that
    # visits every new stream never ends. The shutdown runs in a child
    # process, so that such a regression fails the test instead of hanging.
    test "timeout records that come back with a new identity end the flush" do
      script = <<~'RUBY'
        require "fluent/test"
        require "fluent/plugin/filter_concat"
        Test::Unit::AutoRunner.need_auto_run = false
        Fluent::Test.setup
        Fluent::Engine.configure(Fluent::Config.parse(<<~CONF, "(test)", ".", true))
          <label @X>
            <filter app.**>
              @type record_transformer
              enable_ruby true
              <record>
                cid ${record["cid"].to_i + 1}
              </record>
            </filter>
            <filter app.**>
              @type concat
              key message
              n_lines 2
              stream_identity_key cid
              flush_interval 0
              timeout_label @X
            </filter>
            <match app.**>
              @type null
            </match>
          </label>
        CONF
        agent = Fluent::Engine.root_agent
        agent.start
        label = agent.find_label("@X")
        errors = []
        label.event_router.define_singleton_method(:emit_error_event) {|_tag, _time, record, e| errors << [record["message"], e.class.name] }
        label.event_router.emit("app.log", Fluent::Engine.now, { "cid" => "0", "message" => "a1" })
        agent.shutdown
        puts errors.inspect
      RUBY
      lib = File.expand_path("../../lib", __dir__)
      reader, writer = IO.pipe
      pid = Process.spawn(RbConfig.ruby, "-I", lib, "-e", script, out: writer, err: File::NULL)
      writer.close
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30
      status = nil
      loop do
        _, status = Process.wait2(pid, Process::WNOHANG)
        break if status
        if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
          Process.kill(:KILL, pid)
          Process.wait(pid)
          flunk("the shutdown flush did not end in 30 seconds")
        end
        sleep 0.1
      end
      output = reader.read
      reader.close
      assert_true(status.success?, output)
      assert_equal(%Q([["a1", "Fluent::Plugin::ConcatFilter::TimeoutError"]]\n), output)
    end
  end

  sub_test_case "overflow" do
    test "ignore" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 10
        buffer_overflow_method ignore
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 1", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 2", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 3", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 4", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1\n message 2\nend" },
        { "container_id" => "1", "message" => "start\n message 3\n message 4\nend" },
      ]
      assert_equal(expected, filtered)
    end

    test "truncate" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 60
        buffer_overflow_method truncate
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 1", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 2", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 3", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 4", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => " message 2" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => " message 4" },
      ]
      assert_equal(expected, filtered)
    end

    test "drop" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 100
        buffer_overflow_method drop
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 1", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 2", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 3", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 4", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "end" },
        { "container_id" => "1", "message" => "end" },
      ]
      assert_equal(expected, filtered)
    end

    test "new" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 90
        buffer_overflow_method new
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 1", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 2", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
        { "container_id" => "1", "message" => "start", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 3", "partial_message" => "true" },
        { "container_id" => "1", "message" => " message 4", "partial_message" => "true" },
        { "container_id" => "1", "message" => "end", "partial_message" => "false" },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => " message 1" },
        { "container_id" => "1", "message" => " message 2" },
        { "container_id" => "1", "message" => "end" },
        { "container_id" => "1", "message" => "start" },
        { "container_id" => "1", "message" => " message 3" },
        { "container_id" => "1", "message" => " message 4" },
        { "container_id" => "1", "message" => "end" },
      ]
      assert_equal(expected, filtered)
    end

    data(
      "truncate" => ["truncate", [{ "message" => "end" }]],
      "drop" => ["drop", [{ "message" => "end" }]],
      "new" => ["new", [{ "message" => "x" * 60 }, { "message" => "end" }]],
    )
    test "record bigger than buffer_limit_size on an empty buffer" do |(method, expected)|
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 50
        buffer_overflow_method #{method}
      CONFIG
      messages = [
        { "message" => "x" * 60, "partial_message" => "true" },
        { "message" => "end", "partial_message" => "false" },
      ]
      d = create_driver(config)
      d.run(default_tag: "test") do
        messages.each do |message|
          d.feed(@time, message)
        end
      end
      assert_equal([[], expected], [d.error_events, d.filtered_records])
    end

    data(
      "truncate" => ["truncate", []],
      "drop" => ["drop", []],
      "new" => ["new", [{ "message" => "x" * 60 }]],
    )
    test "last record bigger than buffer_limit_size on an empty buffer" do |(method, expected)|
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 50
        buffer_overflow_method #{method}
      CONFIG
      d = create_driver(config)
      d.run(default_tag: "test") do
        d.feed(@time, { "message" => "x" * 60, "partial_message" => "false" })
      end
      assert_equal([[], expected], [d.error_events, d.filtered_records])
    end

    test "last record overflows a non-empty buffer with drop" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 60
        buffer_overflow_method drop
      CONFIG
      d = create_driver(config)
      d.run(default_tag: "test") do
        d.feed(@time, { "message" => "a" * 20, "partial_message" => "true" })
        d.feed(@time, { "message" => "b" * 20, "partial_message" => "false" })
      end
      assert_equal([[], []], [d.error_events, d.filtered_records])
    end

    test "non-string values" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 120
        buffer_overflow_method new
      CONFIG
      messages = [
        { "container_id" => "1", "message" => "start", "partial_message" => "true", "other" => 1 },
        { "container_id" => "1", "message" => " message 1", "partial_message" => "true", "other" => [1, 2, 3] },
        { "container_id" => "1", "message" => " message 2", "partial_message" => "true" , "other" => { "key" => "value" } },
        { "container_id" => "1", "message" => "end", "partial_message" => "false", "other" => true },
      ]
      filtered = filter(config, messages, wait: 3)
      expected = [
        { "container_id" => "1", "message" => "start\n message 1", "other" => 1 },
        { "container_id" => "1", "message" => " message 2", "other" => { "key" => "value" } },
        { "container_id" => "1", "message" => "end", "other" => true },
      ]
      assert_equal(expected, filtered)
    end

    test "new keeps the time of the overflowing record with use_first_timestamp" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 80
        buffer_overflow_method new
        use_first_timestamp true
      CONFIG
      messages = [
        [@time, { "message" => "a" * 20, "partial_message" => "true" }],
        [@time + 3, { "message" => "b" * 20, "partial_message" => "true" }],
        [@time + 5, { "message" => "end", "partial_message" => "false" }],
      ]
      filtered = filter_with_time(config, messages)
      expected = [
        [@time, { "message" => "a" * 20 }],
        [@time + 3, { "message" => "#{"b" * 20}\nend" }],
      ]
      assert_equal(expected, filtered)
    end

    test "new keeps the time of an overflowing last part with use_first_timestamp" do
      config = <<-CONFIG
        key message
        partial_key partial_message
        partial_value true
        keep_partial_key false
        buffer_limit_size 80
        buffer_overflow_method new
        use_first_timestamp true
      CONFIG
      messages = [
        [@time, { "message" => "a" * 20, "partial_message" => "true" }],
        [@time + 3, { "message" => "b" * 20, "partial_message" => "false" }],
      ]
      filtered = filter_with_time(config, messages)
      expected = [
        [@time, { "message" => "a" * 20 }],
        [@time + 3, { "message" => "b" * 20 }],
      ]
      assert_equal(expected, filtered)
    end
  end
end
