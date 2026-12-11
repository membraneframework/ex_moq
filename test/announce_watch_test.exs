defmodule ExMoQ.AnnounceWatchTest do
  @moduledoc false

  use ExUnit.Case, async: true

  alias ExMoQ.Native
  alias ExMoQ.Testing.Relay

  @moduletag :integration

  @timeout 10_000

  setup_all do
    [relay: Relay.start_supervised!()]
  end

  setup do
    [broadcast: "watch-#{System.unique_integer([:positive])}.hang"]
  end

  test "reports an announce and a retract", %{relay: relay, broadcast: broadcast} do
    watcher = connect!(relay)
    {:ok, watch} = Native.watch_announced(watcher, 7, self())

    publisher = connect!(relay)
    {:ok, producer} = Native.create_broadcast_producer(publisher, broadcast)
    assert_receive {:moq_announced, 7, ^broadcast}, @timeout

    :ok = Native.close_broadcast_producer(producer)
    assert_receive {:moq_unannounced, 7, ^broadcast}, @timeout

    :ok = Native.close_announce_watch(watch)
    close!([publisher, watcher])
  end

  test "replays a live broadcast to a watch that starts later", %{
    relay: relay,
    broadcast: broadcast
  } do
    publisher = connect!(relay)
    {:ok, producer} = Native.create_broadcast_producer(publisher, broadcast)

    observer = connect!(relay)
    {:ok, observer_watch} = Native.watch_announced(observer, 1, self())
    assert_receive {:moq_announced, 1, ^broadcast}, @timeout

    watcher = connect!(relay)
    {:ok, watch} = Native.watch_announced(watcher, 2, self())
    assert_receive {:moq_announced, 2, ^broadcast}, @timeout

    :ok = Native.close_announce_watch(watch)
    :ok = Native.close_announce_watch(observer_watch)
    :ok = Native.close_broadcast_producer(producer)
    close!([watcher, observer, publisher])
  end

  test "sends nothing after the watch is closed", %{relay: relay, broadcast: broadcast} do
    watcher = connect!(relay)
    {:ok, watch} = Native.watch_announced(watcher, 3, self())
    :ok = Native.close_announce_watch(watch)
    :ok = Native.close_announce_watch(watch)

    publisher = connect!(relay)
    {:ok, producer} = Native.create_broadcast_producer(publisher, broadcast)
    refute_receive {:moq_announced, 3, _path}, 1_000

    :ok = Native.close_broadcast_producer(producer)
    close!([publisher, watcher])
  end

  test "retracts the broadcasts of a publisher session that ends", %{
    relay: relay,
    broadcast: broadcast
  } do
    watcher = connect!(relay)
    {:ok, watch} = Native.watch_announced(watcher, 4, self())

    publisher = connect!(relay)
    {:ok, _producer} = Native.create_broadcast_producer(publisher, broadcast)
    assert_receive {:moq_announced, 4, ^broadcast}, @timeout

    :ok = Native.close_session(publisher)
    assert_receive {:moq_unannounced, 4, ^broadcast}, @timeout

    :ok = Native.close_announce_watch(watch)
    close!([watcher])
  end

  defp connect!(relay) do
    {:ok, session} = Native.create_session(relay.tcp, self(), false)
    assert_receive :moq_connected, @timeout
    session
  end

  defp close!(sessions), do: Enum.each(sessions, &(:ok = Native.close_session(&1)))
end
