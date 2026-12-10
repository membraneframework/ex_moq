defmodule ExMoQ.NativeTest do
  @moduledoc false

  use ExUnit.Case, async: true

  alias ExMoQ.Native
  alias ExMoQ.Testing.Relay
  alias ExMoQ.WebCodecs

  @moduletag :integration

  @track "video"

  setup_all do
    [relay: Relay.start_supervised!()]
  end

  setup do
    [broadcast: "ex-moq/native-#{System.unique_integer([:positive])}"]
  end

  test "subscribing to a track the broadcast does not carry fails with :moq_track_error", %{
    broadcast: broadcast,
    relay: relay
  } do
    {:ok, pub_session} = Native.create_session(relay.tcp, self(), false)
    {:ok, sub_session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, 10_000
    assert_receive :moq_connected, 10_000

    {:ok, producer} = Native.create_broadcast_producer(pub_session, broadcast)
    {:ok, consumer} = Native.create_broadcast_consumer(sub_session, broadcast, self())
    assert_receive {:moq_broadcast_ready, ^broadcast}, 10_000

    ghost_token = 1
    :ok = Native.subscribe_track(consumer, "ghost", ghost_token, %ExMoQ.Subscription{})
    assert_receive {:moq_track_error, ^ghost_token, _reason}, 10_000

    :ok = Native.close_broadcast_consumer(consumer)
    :ok = Native.close_broadcast_producer(producer)
    :ok = Native.close_session(sub_session)
    :ok = Native.close_session(pub_session)
  end

  test "send_frame before the first keyframe reports :missing_keyframe", %{
    broadcast: broadcast,
    relay: relay
  } do
    {:ok, session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, 10_000

    {:ok, producer} = Native.create_broadcast_producer(session, broadcast)
    :ok = Native.add_track(producer, @track, h264_format(), 60, :legacy, 0)

    assert :missing_keyframe =
             Native.send_frame(producer, @track, 0, false, "delta before any group")

    assert :ok = Native.send_frame(producer, @track, 0, true, "keyframe opens a group")
    assert :ok = Native.send_frame(producer, @track, 40_000_000, false, "delta within the group")

    :ok = Native.close_broadcast_producer(producer)
    :ok = Native.close_session(session)
  end

  test "update_track on a removed track errors instead of touching the catalog", %{
    broadcast: broadcast,
    relay: relay
  } do
    {:ok, pub_session} = Native.create_session(relay.tcp, self(), false)
    {:ok, sub_session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, 10_000
    assert_receive :moq_connected, 10_000

    {:ok, producer} = Native.create_broadcast_producer(pub_session, broadcast)
    {:ok, consumer} = Native.create_broadcast_consumer(sub_session, broadcast, self())
    assert_receive {:moq_broadcast_ready, ^broadcast}, 10_000

    track_format = h264_format()
    :ok = Native.add_track(producer, @track, track_format, 60, :legacy, 0)

    await_renditions(broadcast, &(&1 == %{@track => track_format}))

    # A name the broadcast already carries cannot be added again.
    assert {:error, _reason} = Native.add_track(producer, @track, track_format, 60, :legacy, 0)

    :ok = Native.remove_track(producer, @track)
    await_renditions(broadcast, &(&1 == %{}))

    # An update under the removed name must not resurrect its rendition.
    assert {:error, _reason} = Native.update_track(producer, @track, track_format)
    refute_receive {:moq_catalog, _path, _renditions}, 500

    # The name is free for reuse, and updates then target the successor track.
    :ok = Native.add_track(producer, @track, track_format, 60, :legacy, 0)

    await_renditions(broadcast, &(&1 == %{@track => track_format}))

    track_format2 = h264_format(1920)
    assert :ok = Native.update_track(producer, @track, track_format2)

    await_renditions(broadcast, &(&1 == %{@track => track_format2}))

    :ok = Native.close_broadcast_consumer(consumer)
    :ok = Native.close_broadcast_producer(producer)
    :ok = Native.close_session(sub_session)
    :ok = Native.close_session(pub_session)
  end

  test "send_frame errors after the broadcast producer is closed", %{
    broadcast: broadcast,
    relay: relay
  } do
    {:ok, session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, 10_000

    {:ok, producer} = Native.create_broadcast_producer(session, broadcast)

    :ok = Native.add_track(producer, @track, h264_format(), 60, :legacy, 0)
    assert :ok = Native.send_frame(producer, @track, 0, true, "frame")

    :ok = Native.close_broadcast_producer(producer)
    assert {:error, _reason} = Native.send_frame(producer, @track, 40_000_000, true, "frame")

    :ok = Native.close_session(session)
  end

  test "unsubscribe_track stops a live subscription", %{
    broadcast: broadcast,
    relay: relay
  } do
    {:ok, pub_session} = Native.create_session(relay.tcp, self(), false)
    {:ok, sub_session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, 10_000
    assert_receive :moq_connected, 10_000

    {:ok, producer} = Native.create_broadcast_producer(pub_session, broadcast)
    {:ok, consumer} = Native.create_broadcast_consumer(sub_session, broadcast, self())
    assert_receive {:moq_broadcast_ready, ^broadcast}, 10_000

    track_format = h264_format()
    :ok = Native.add_track(producer, @track, track_format, 60, :legacy, 0)

    await_renditions(broadcast, &(&1 == %{@track => track_format}))

    early_token = 1
    :ok = Native.subscribe_track(consumer, @track, early_token, %ExMoQ.Subscription{})

    :ok = Native.send_frame(producer, @track, 0, true, "before")
    assert_receive {:moq_frame, ^early_token, "before", _timestamp, true}, 10_000

    :ok = Native.unsubscribe_track(consumer, early_token)

    # Consumer commands are processed in order, so once a frame reaches this
    # later subscription the unsubscribe has been handled too.
    late_token = 2
    :ok = Native.subscribe_track(consumer, @track, late_token, %ExMoQ.Subscription{})

    :ok = Native.send_frame(producer, @track, 40_000_000, true, "after")

    # The frame reaching the live subscription proves it made the round trip;
    # the unsubscribed one must stay silent.
    assert_receive {:moq_frame, ^late_token, "after", _timestamp, true}, 10_000
    refute_receive {:moq_frame, ^early_token, _payload, _timestamp, _keyframe?}, 500

    :ok = Native.close_broadcast_consumer(consumer)
    :ok = Native.close_broadcast_producer(producer)
    :ok = Native.close_session(sub_session)
    :ok = Native.close_session(pub_session)
  end

  test "update_subscription leaves a live subscription flowing", %{
    broadcast: broadcast,
    relay: relay
  } do
    {:ok, pub_session} = Native.create_session(relay.tcp, self(), false)
    {:ok, sub_session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, 10_000
    assert_receive :moq_connected, 10_000

    {:ok, producer} = Native.create_broadcast_producer(pub_session, broadcast)
    {:ok, consumer} = Native.create_broadcast_consumer(sub_session, broadcast, self())
    assert_receive {:moq_broadcast_ready, ^broadcast}, 10_000

    track_format = h264_format()
    :ok = Native.add_track(producer, @track, track_format, 60, :legacy, 0)
    await_renditions(broadcast, &(&1 == %{@track => track_format}))

    token = 1
    :ok = Native.subscribe_track(consumer, @track, token, %ExMoQ.Subscription{priority: 10})

    # Queued behind the subscribe, so it is applied as soon as the subscription is established.
    assert :ok =
             Native.update_subscription(consumer, token, %ExMoQ.Subscription{priority: 200})

    :ok = Native.send_frame(producer, @track, 0, true, "first")
    assert_receive {:moq_frame, ^token, "first", _timestamp, true}, 10_000

    assert :ok =
             Native.update_subscription(consumer, token, %ExMoQ.Subscription{
               priority: nil,
               latency_ns: 500_000_000
             })

    # A token without a live subscription is ignored.
    assert :ok = Native.update_subscription(consumer, 999, %ExMoQ.Subscription{priority: 1})

    for group <- 1..5 do
      payload = "group #{group}"
      :ok = Native.send_frame(producer, @track, group * 40_000_000, true, payload)
      assert_receive {:moq_frame, ^token, ^payload, _timestamp, true}, 10_000
    end

    refute_receive {:moq_track_error, _token, _reason}, 200

    :ok = Native.remove_track(producer, @track)
    assert_receive {:moq_track_finished, ^token}, 10_000

    :ok = Native.close_broadcast_consumer(consumer)
    :ok = Native.close_broadcast_producer(producer)
    :ok = Native.close_session(sub_session)
    :ok = Native.close_session(pub_session)
  end

  test "update_subscription on a closed broadcast consumer reports :consumer_closed", %{
    broadcast: broadcast,
    relay: relay
  } do
    {:ok, pub_session} = Native.create_session(relay.tcp, self(), false)
    {:ok, sub_session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, 10_000
    assert_receive :moq_connected, 10_000

    {:ok, producer} = Native.create_broadcast_producer(pub_session, broadcast)
    {:ok, consumer} = Native.create_broadcast_consumer(sub_session, broadcast, self())
    assert_receive {:moq_broadcast_ready, ^broadcast}, 10_000

    :ok = Native.close_broadcast_consumer(consumer)

    assert await_consumer_closed(consumer, 100) == {:error, :consumer_closed}

    :ok = Native.close_broadcast_producer(producer)
    :ok = Native.close_session(sub_session)
    :ok = Native.close_session(pub_session)
  end

  test "a subscription joining late with `group_start: 0` receives all cached groups", %{
    broadcast: broadcast,
    relay: relay
  } do
    {:ok, pub_session} = Native.create_session(relay.tcp, self(), false)
    {:ok, sub_session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, 10_000
    assert_receive :moq_connected, 10_000

    {:ok, producer} = Native.create_broadcast_producer(pub_session, broadcast)
    {:ok, consumer} = Native.create_broadcast_consumer(sub_session, broadcast, self())
    assert_receive {:moq_broadcast_ready, ^broadcast}, 10_000

    track_format = h264_format()
    :ok = Native.add_track(producer, @track, track_format, 60, :legacy, 0)
    await_renditions(broadcast, &(&1 == %{@track => track_format}))

    frames_per_group = 5
    groups_before = 8

    publish_group = fn group ->
      for frame <- 0..(frames_per_group - 1) do
        timestamp_ns = (group * frames_per_group + frame) * 40_000_000
        :ok = Native.send_frame(producer, @track, timestamp_ns, frame == 0, "g#{group}f#{frame}")
      end
    end

    Enum.each(0..(groups_before - 1), publish_group)

    token = 1

    :ok =
      Native.subscribe_track(consumer, @track, token, %ExMoQ.Subscription{
        group_start: 0,
        latency_ns: 10_000_000_000
      })

    publish_group.(groups_before)

    expected =
      for group <- 0..groups_before, frame <- 0..(frames_per_group - 1), do: "g#{group}f#{frame}"

    received =
      for _payload <- expected do
        assert_receive {:moq_frame, ^token, payload, _timestamp, _keyframe?}, 10_000
        payload
      end

    assert received == expected

    :ok = Native.remove_track(producer, @track)
    assert_receive {:moq_track_finished, ^token}, 10_000

    :ok = Native.close_broadcast_consumer(consumer)
    :ok = Native.close_broadcast_producer(producer)
    :ok = Native.close_session(sub_session)
    :ok = Native.close_session(pub_session)
  end

  # Receives :moq_catalog snapshots in arrival order until one satisfies
  # `matcher`, returning it. Intermediate snapshots are consumed on the way.
  defp await_renditions(broadcast, matcher) do
    assert_receive {:moq_catalog, ^broadcast, renditions}, 10_000

    if matcher.(renditions) do
      renditions
    else
      await_renditions(broadcast, matcher)
    end
  end

  # The close command is handled asynchronously, so updates are accepted until
  # the consumer's task has stopped.
  defp await_consumer_closed(_consumer, 0), do: :ok

  defp await_consumer_closed(consumer, attempts) do
    case Native.update_subscription(consumer, 1, %ExMoQ.Subscription{}) do
      :ok ->
        Process.sleep(20)
        await_consumer_closed(consumer, attempts - 1)

      {:error, :consumer_closed} = error ->
        error
    end
  end

  defp h264_format(width \\ 1280) do
    %WebCodecs.VideoTrackFormat{
      params: %WebCodecs.VideoTrackParams{width: width, height: 720, framerate: 30.0},
      description: <<>>,
      codec: %WebCodecs.H264Codec{in_band: true, profile: 66, constraints: 0, level: 30}
    }
  end
end
