defmodule ExMoQ.DataTrackTest do
  @moduledoc false

  use ExUnit.Case, async: true

  alias ExMoQ.{DataTrackFormat, Native, Subscription, WebCodecs}
  alias ExMoQ.Testing.Relay

  @moduletag :integration

  @timeout 10_000
  @token 1
  @pts 3_600_000_123_000

  setup_all do
    [relay: Relay.start_supervised!()]
  end

  setup %{relay: relay} do
    broadcast = "ex-moq/data-#{System.unique_integer([:positive])}"
    publisher = connect!(relay)
    subscriber = connect!(relay)

    {:ok, producer} = Native.create_broadcast_producer(publisher, broadcast)
    {:ok, consumer} = Native.create_broadcast_consumer(subscriber, broadcast, self())

    on_exit(fn ->
      Native.close_broadcast_consumer(consumer)
      Native.close_broadcast_producer(producer)
      Native.close_session(subscriber)
      Native.close_session(publisher)
    end)

    [broadcast: broadcast, producer: producer, consumer: consumer]
  end

  for kind <- [:json, :binary], mode <- [:snapshot, :stream], compression <- [nil, :deflate] do
    @format %DataTrackFormat{
      kind: kind,
      mode: mode,
      compression: compression,
      content_type: "application/geo+json",
      extra: ~s({"x-crs":"EPSG:4326"})
    }

    test "#{kind} #{mode} with compression #{inspect(compression)} keeps values and timestamps",
         context do
      format = @format
      :ok = Native.add_data_track(context.producer, "geo", format, nil)
      assert %{"geo" => ^format} = await_data(context.broadcast, &is_map_key(&1, "geo"))

      :ok = Native.subscribe_track(context.consumer, "geo", @token, subscription())

      for n <- 0..4 do
        :ok = Native.send_data(context.producer, "geo", @pts + n * 40_000_000, ~s({"lat":#{n}}))
        assert_value(~s({"lat":#{n}}), @pts + n * 40_000_000)
      end
    end
  end

  test "remove_track retires the catalog entry and finishes the track", context do
    :ok = Native.add_data_track(context.producer, "geo", geo(), nil)
    await_data(context.broadcast, &is_map_key(&1, "geo"))
    :ok = Native.subscribe_track(context.consumer, "geo", @token, subscription())
    :ok = Native.send_data(context.producer, "geo", @pts, "1")
    assert_value("1", @pts)

    :ok = Native.remove_track(context.producer, "geo")
    assert_receive {:moq_track_finished, @token}, @timeout
    assert %{} == await_data(context.broadcast, &(not is_map_key(&1, "geo")))
  end

  test "a broadcast without data tracks sends no data catalog", context do
    :ok = Native.add_track(context.producer, "audio", opus(), nil, :legacy, 0)
    assert_receive {:moq_catalog, _path, %{"audio" => _format}}, @timeout
    refute_received {:moq_data_catalog, _path, _tracks}
  end

  test "a refused value leaves the track usable", context do
    :ok = Native.add_track(context.producer, "audio", opus(), nil, :legacy, 0)
    :ok = Native.add_data_track(context.producer, "geo", geo(), nil)
    await_data(context.broadcast, &is_map_key(&1, "geo"))
    :ok = Native.subscribe_track(context.consumer, "geo", @token, subscription())

    too_large = ~s("#{String.duplicate("a", 5_000_000)}")

    assert {:error, :invalid_json} = Native.send_data(context.producer, "geo", 0, "{nope")
    assert {:error, :invalid_json} = Native.send_data(context.producer, "geo", 0, <<?", 255, ?">>)
    assert {:error, :payload_too_large} = Native.send_data(context.producer, "geo", 0, too_large)
    assert {:error, :invalid_json} = Native.send_data(context.producer, "geo", 0, nested(200))
    assert {:error, :invalid_json} = Native.send_data(context.producer, "geo", 0, "1e999")
    assert {:error, :unknown_track} = Native.send_data(context.producer, "nope", 0, "1")
    assert {:error, :kind_mismatch} = Native.send_data(context.producer, "audio", 0, "1")

    :ok = Native.send_data(context.producer, "geo", @pts, "1")
    assert_value("1", @pts)
  end

  test "a timestamp that the wire cannot hold is refused", context do
    :ok = Native.add_data_track(context.producer, "log", %{geo() | mode: :stream}, nil)
    await_data(context.broadcast, &is_map_key(&1, "log"))
    :ok = Native.subscribe_track(context.consumer, "log", @token, subscription())

    for timestamp <- [2 ** 62, 2 ** 64 - 1, 2 ** 64, -1] do
      assert {:error, :invalid_timestamp} =
               Native.send_data(context.producer, "log", timestamp, "1")
    end

    assert_raise ArgumentError, fn -> Native.send_data(context.producer, "log", nil, "1") end

    latest = div(2 ** 62 - 1, 1000) * 1000
    :ok = Native.send_data(context.producer, "log", latest, "2")
    assert_value("2", latest)
  end

  test "track names are unique across data and media", context do
    :ok = Native.add_track(context.producer, "a", opus(), nil, :legacy, 0)
    :ok = Native.add_data_track(context.producer, "d", geo(), nil)

    assert {:error, :track_already_exists} =
             Native.add_data_track(context.producer, "a", geo(), nil)

    assert {:error, :track_already_exists} =
             Native.add_track(context.producer, "d", opus(), nil, :legacy, 0)
  end

  test "extra must be an object without the fields of the format", context do
    for extra <- ["[]", "{", ~s({"mode":"stream"}), ~s({"x-crs":1,"track":"e"})] do
      assert {:error, :invalid_extra} =
               Native.add_data_track(context.producer, "e", %{geo() | extra: extra}, nil)
    end

    :ok = Native.add_data_track(context.producer, "e", geo(), nil)
  end

  test "a late subscriber gets the newest snapshot and the whole log", context do
    :ok = Native.add_data_track(context.producer, "geo", geo(), nil)
    :ok = Native.add_data_track(context.producer, "log", %{geo() | mode: :stream}, nil)

    for n <- 0..9, track <- ["geo", "log"] do
      :ok = Native.send_data(context.producer, track, @pts + n, "#{n}")
    end

    await_data(context.broadcast, &(map_size(&1) == 2))
    :ok = Native.subscribe_track(context.consumer, "geo", 1, %Subscription{})
    :ok = Native.subscribe_track(context.consumer, "log", 2, %Subscription{})

    for n <- 0..9 do
      value = "#{n}"
      assert_receive {:moq_frame, 2, ^value, _pts, true}, @timeout
    end

    assert_receive {:moq_frame, 1, "9", _pts, true}, @timeout
    refute_received {:moq_frame, 1, _value, _pts, true}
  end

  test "a new subscription to a live log on the same consumer continues it", context do
    log = %{geo() | mode: :stream, compression: :deflate}
    :ok = Native.add_data_track(context.producer, "log", log, nil)
    await_data(context.broadcast, &is_map_key(&1, "log"))

    :ok = Native.send_data(context.producer, "log", @pts, "0")
    :ok = Native.subscribe_track(context.consumer, "log", 1, subscription())
    assert_receive {:moq_frame, 1, "0", _pts, true}, @timeout
    :ok = Native.unsubscribe_track(context.consumer, 1)
    :ok = Native.subscribe_track(context.consumer, "log", 2, subscription())
    assert_receive {:moq_frame, 2, "0", _pts, true}, @timeout

    for n <- 1..20 do
      value = "#{n}"
      :ok = Native.send_data(context.producer, "log", @pts + n, value)
      assert_receive {:moq_frame, 2, ^value, _pts, true}, @timeout
    end

    refute_received {:moq_track_error, 2, _reason}
  end

  test "a full log refuses values and stays readable", context do
    :ok = Native.add_data_track(context.producer, "log", %{geo() | mode: :stream}, nil)

    for n <- 0..8191, do: :ok = Native.send_data(context.producer, "log", n, "#{n}")
    assert {:error, :stream_full} = Native.send_data(context.producer, "log", 8192, "8192")

    await_data(context.broadcast, &is_map_key(&1, "log"))
    :ok = Native.subscribe_track(context.consumer, "log", @token, subscription())
    assert_receive {:moq_frame, @token, "8191", _pts, true}, @timeout
  end

  test "a value over max_payload is dropped and the next one arrives", context do
    :ok = Native.add_data_track(context.producer, "geo", geo(), nil)
    await_data(context.broadcast, &is_map_key(&1, "geo"))

    :ok =
      Native.subscribe_track(context.consumer, "geo", @token, %{subscription() | max_payload: 8})

    :ok = Native.send_data(context.producer, "geo", @pts, ~s("0123456789"))
    assert_receive {:moq_data_dropped, @token, _reason}, @timeout

    :ok = Native.send_data(context.producer, "geo", @pts, "1")
    assert_value("1", @pts)
  end

  test "a value over max_payload in a log is lost alone, but ends a compressed log", context do
    small = %{subscription() | max_payload: 8}

    for {track, token, compression} <- [{"plain", 1, nil}, {"packed", 2, :deflate}] do
      format = %{geo() | mode: :stream, compression: compression}
      :ok = Native.add_data_track(context.producer, track, format, nil)
      await_data(context.broadcast, &is_map_key(&1, track))
      :ok = Native.subscribe_track(context.consumer, track, token, small)

      :ok = Native.send_data(context.producer, track, @pts, "1")
      assert_receive {:moq_frame, ^token, "1", @pts, true}, @timeout
      :ok = Native.send_data(context.producer, track, @pts, ~s("0123456789"))
      :ok = Native.send_data(context.producer, track, @pts, "2")
    end

    assert_receive {:moq_data_dropped, 1, _reason}, @timeout
    assert_receive {:moq_frame, 1, "2", @pts, true}, @timeout
    assert_receive {:moq_track_error, 2, _reason}, @timeout
    refute_received {:moq_frame, 2, "2", _pts, true}
  end

  test "a snapshot track over the rate limit skips to its newest value", context do
    format = %DataTrackFormat{kind: :binary, mode: :snapshot}
    :ok = Native.add_data_track(context.producer, "blob", format, nil)
    await_data(context.broadcast, &is_map_key(&1, "blob"))
    :ok = Native.subscribe_track(context.consumer, "blob", @token, subscription())

    blob = :binary.copy(<<0>>, 512 * 1024)

    for n <- 1..40,
        do: :ok = Native.send_data(context.producer, "blob", @pts + n, <<n, blob::binary>>)

    assert receive_until(40, 0) < 20
  end

  test "KLV sets with one timestamp all arrive in order", context do
    format = %DataTrackFormat{
      kind: :binary,
      mode: :snapshot,
      content_type: "application/smpte336m"
    }

    :ok = Native.add_data_track(context.producer, "klv", format, nil)
    await_data(context.broadcast, &is_map_key(&1, "klv"))
    :ok = Native.subscribe_track(context.consumer, "klv", @token, subscription())

    sets =
      for pts <- 1..200, set <- ["position", "security"], do: {pts * 1_000_000, "#{set} #{pts}"}

    for {pts, set} <- sets, do: :ok = Native.send_data(context.producer, "klv", pts, set)

    received =
      for _set <- sets do
        assert_receive {:moq_frame, @token, set, pts, true}, @timeout
        {pts, set}
      end

    assert received == sets
  end

  test "media goes on while large values are compressed", context do
    :ok = Native.add_track(context.producer, "audio", opus(), nil, :legacy, 0)
    format = %DataTrackFormat{kind: :binary, mode: :snapshot, compression: :deflate}
    :ok = Native.add_data_track(context.producer, "blob", format, nil)
    blob = :crypto.strong_rand_bytes(4 * 1024 * 1024)

    data =
      Task.async(fn ->
        for n <- 1..5, do: :ok = Native.send_data(context.producer, "blob", n, blob)
      end)

    started = System.monotonic_time()
    sends = send_audio_until(context.producer, data, [])
    one_blob = div(System.monotonic_time() - started, 5)

    assert length(sends) > 10
    assert Enum.max(sends) < div(one_blob, 2)
  end

  test "a data track on an .msf broadcast is refused, and its media goes on", %{relay: relay} do
    broadcast = "ex-moq/data-#{System.unique_integer([:positive])}.msf"
    publisher = connect!(relay)
    subscriber = connect!(relay)
    {:ok, producer} = Native.create_broadcast_producer(publisher, broadcast)
    {:ok, consumer} = Native.create_broadcast_consumer(subscriber, broadcast, self())

    on_exit(fn ->
      Native.close_broadcast_consumer(consumer)
      Native.close_broadcast_producer(producer)
      Native.close_session(subscriber)
      Native.close_session(publisher)
    end)

    :ok = Native.add_track(producer, "audio", opus(), nil, :legacy, 0)

    assert {:error, :data_tracks_unsupported} =
             Native.add_data_track(producer, "geo", geo(), nil)

    assert {:error, :unknown_track} = Native.send_data(producer, "geo", 0, "1")
    assert_receive {:moq_catalog, ^broadcast, %{"audio" => _format}}, @timeout

    refute_received {:moq_data_catalog, ^broadcast, _tracks}
  end

  test "a data track cannot take the name of the media timeline", context do
    assert {:error, :track_already_exists} =
             Native.add_data_track(context.producer, "timeline.z", geo(), nil)

    assert {:error, :track_already_exists} =
             Native.add_track(context.producer, "timeline.z", opus(), nil, :legacy, 0)

    assert :ok = Native.add_track(context.producer, "audio", opus(), nil, :legacy, 0)
  end

  test "a data track that the catalog cannot hold does not block other tracks", context do
    name = String.duplicate("n", 33 * 1024 * 1024)
    assert {:error, _reason} = Native.add_data_track(context.producer, name, geo(), nil)
    assert :ok = Native.add_track(context.producer, "audio", opus(), nil, :legacy, 0)
  end

  defp send_audio_until(producer, task, durations) do
    started = System.monotonic_time()
    :ok = Native.send_frame(producer, "audio", length(durations) * 1_000_000, true, "opus")
    durations = [System.monotonic_time() - started | durations]

    case Task.yield(task, 1) do
      nil -> send_audio_until(producer, task, durations)
      {:ok, _finished} -> durations
    end
  end

  defp receive_until(last, count) do
    assert_receive {:moq_frame, @token, <<n, _blob::binary>>, _pts, true}, @timeout
    if n == last, do: count + 1, else: receive_until(last, count + 1)
  end

  defp nested(depth), do: String.duplicate("[", depth) <> String.duplicate("]", depth)

  defp assert_value(value, pts),
    do: assert_receive({:moq_frame, @token, ^value, ^pts, true}, @timeout)

  defp await_data(broadcast, matcher) do
    assert_receive {:moq_data_catalog, ^broadcast, tracks}, @timeout
    if matcher.(tracks), do: tracks, else: await_data(broadcast, matcher)
  end

  defp subscription(), do: %Subscription{latency_ns: 1_000_000_000}

  defp geo(), do: %DataTrackFormat{kind: :json, mode: :snapshot}

  defp opus() do
    %WebCodecs.AudioTrackFormat{
      params: %WebCodecs.AudioTrackParams{sample_rate: 48_000, channels: 2},
      codec: :opus
    }
  end

  defp connect!(relay) do
    {:ok, session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, @timeout
    session
  end
end
