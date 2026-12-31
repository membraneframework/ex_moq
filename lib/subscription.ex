defmodule ExMoQ.Subscription do
  @moduledoc """
  Parameters of a track subscription.

  Fields map onto [`moq_net::track::Subscription`](https://docs.rs/moq-net/0.3/moq_net/track/struct.Subscription.html).

    * `priority` - delivery priority, higher is sent first.
      `nil` uses the [hang default](https://docs.rs/hang/0.21/hang/catalog/constant.PRIORITY.html)
      for the track's media kind. For a data track that is 90, ahead of audio and video.
    * `group_start` - first group to deliver. `nil` starts at the first group the
      publisher serves: the latest one, or an older one if another subscription
      to the same track in this session requested an earlier `group_start`.
    * `latency_ns` - maps to `max_age`: how old a non-latest group may get
      before it is skipped. `0` skips immediately, so a catch-up join needs a
      budget covering the backlog. Defaults to `0`.
      It is also the longest wait for a delayed value of a KLV track,
      see `ExMoQ.Native.subscribe_track/4`. With `0`, KLV values can be lost or out of order.
    * `max_payload` - largest value, after decompression, that a data track may deliver, in bytes.
      A larger value is dropped, and in a compressed `:stream` track it ends the subscription.
      Media tracks ignore it. Defaults to 4 MiB.
  """

  @type t :: %__MODULE__{
          priority: 0..255 | nil,
          group_start: non_neg_integer() | nil,
          latency_ns: non_neg_integer(),
          max_payload: non_neg_integer()
        }
  defstruct priority: nil, group_start: nil, latency_ns: 0, max_payload: 4 * 1024 * 1024
end
