# frozen_string_literal: true

# This integration test verifies that statistics with a duplicate key (librdkafka can report two
# brokers under one name) parse with the json version in the bundle, without a warning or an error.
#
# Run it with the targeted Gemfiles in spec/integrations/gemfiles to cover json before the
# `allow_duplicate_key` option (2.12), json that warns on a duplicate key (2.13) and json that
# raises on it (3.0), e.g.:
#
#   BUNDLE_GEMFILE=spec/integrations/gemfiles/json_3_0.gemfile bundle exec ruby \
#     spec/integrations/statistics_json_duplicate_key_spec.rb
#
# Does not require a Kafka broker.
#
# Exit codes:
# - 0: the statistics were parsed with the last duplicate winning, with nothing logged or warned
# - 1: the statistics did not reach the callback, an error was logged or json warned

require "rdkafka"
require "stringio"

JSON_STATS = '{"brokers":{"localhost:9093/bootstrap":{"nodeid":-1},' \
  '"localhost:9093/bootstrap":{"nodeid":-2}}}'
EXPECTED = { "brokers" => { "localhost:9093/bootstrap" => { "nodeid" => -2 } } }.freeze

puts "json #{JSON::VERSION}"

log = StringIO.new
Rdkafka::Config.logger = Logger.new(log)

received = []
Rdkafka::Config.statistics_callback = ->(stats) { received << stats }

warnings = StringIO.new
original_stderr = $stderr
$stderr = warnings

begin
  result = Rdkafka::Bindings::StatsCallback.call(nil, JSON_STATS, JSON_STATS.bytesize, nil)
ensure
  $stderr = original_stderr
end

exit(1) unless result == Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
exit(1) unless received == [EXPECTED]
exit(1) unless log.string.empty?
exit(1) unless warnings.string.empty?

exit(0)
