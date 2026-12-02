# frozen_string_literal: true

# This integration test verifies that `Consumer#close` fails with `destroy` a `list_offsets`
# whose request is in flight, so a thread already blocked in `wait` on its handle, with no
# timeout, returns at once.
#
# librdkafka drops the result of a request that is in flight when the client is destroyed. The
# background event callback never ran for such an operation, so its handle stayed pending and
# `wait` blocked until its timeout (forever with `max_wait_timeout_ms: nil`).
#
# The response to the ListOffsets request is delayed, so the request is sent and waits for the
# response when the consumer is closed.
#
# No broker is required: it uses librdkafka's mock cluster.
#
# Exit codes:
# - 0: the blocked `wait` raised `destroy` right after `close`
# - 1: the request was not in flight at `close`, or the blocked `wait` did not raise `destroy`
#   right after it

require_relative "support/mock_cluster"

TOPIC = "it-consumer-close-in-flight-#{rand(1_000_000)}"
DELAY_MS = 10_000
WAIT_MS = 2_000

def in_flight?(cluster)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5

  while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    return true unless cluster.request_timestamps(:list_offsets).empty?

    sleep(0.05)
  end

  false
end

MockCluster.run do |cluster|
  cluster.create_topic(TOPIC, 1)
  cluster.start_request_tracking
  cluster.delay_requests(:list_offsets, DELAY_MS)

  consumer = cluster.config("group.id": "it-consumer-close-in-flight").consumer

  begin
    handle = consumer.list_offsets({ TOPIC => [{ partition: 0, offset: :latest }] })

    exit(1) unless in_flight?(cluster)

    waiter = Thread.new do
      handle.wait(max_wait_timeout_ms: nil)
      :resolved
    rescue Rdkafka::RdkafkaError => e
      e.code
    end

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5

    until waiter.status == "sleep" || !waiter.alive?
      break if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      sleep(0.01)
    end

    exit(1) unless waiter.status == "sleep"

    consumer.close

    result = waiter.join(WAIT_MS / 1_000.0)&.value
    waiter.kill

    exit(1) unless result == :destroy
  ensure
    consumer.close
  end
end
