defmodule ExMoQ.Native do
  @moduledoc """
  Elixir bindings to moq-net's native Rust API

  A broadcast carries two kinds of tracks, which share one namespace for their names:

    * media tracks, with encoded audio and video frames:
      `add_track/6`, `update_track/3` and `send_frame/5`
    * data tracks, with JSON documents or opaque binary values:
      `add_data_track/4` and `send_data/4`

  On the consumer side both kinds use `subscribe_track/4`.
  The catalog reports them in separate messages, see `create_broadcast_consumer/3`.
  """
  use Rustler, otp_app: :ex_moq, crate: "ex_moq"

  alias ExMoQ.WebCodecs

  @type session :: reference()
  @type broadcast_producer :: reference()
  @type broadcast_consumer :: reference()
  @type announce_watch :: reference()

  @typedoc """
  Name of a track within a broadcast,
  see `Track` at https://doc.moq.dev/concept/layer/moq-lite.html#terminology.
  """
  @type track :: String.t()

  @typedoc "Wire container a publisher encapsulates a track's frames in."
  @type container :: :legacy | :loc

  @typedoc """
  Caller-chosen opaque integer identifying a track subscription,
  echoed back in the subscription's messages.
  """
  @type token :: integer()

  @typedoc "Reason a broadcast consumer closed."
  @type close_reason :: :ended | :not_announced | :crashed | {:catalog_error, String.t()}

  @doc """
  Connect to a MoQ relay server and prepare a bidirectional session.

  Builds the origins synchronously so subsequent NIFs can
  create broadcast producers and consumers immediately.
  The QUIC handshake completes asynchronously. Sends to `pid`:
    * `:moq_connected`
        once the session is up
    * `{:moq_setup_failed, reason :: String.t()}`
        if establishing the connection fails, e.g. due to timeout
    * `{:moq_disconnected, reason :: String.t()}`
        if the session terminates unexpectedly
  """
  @spec create_session(String.t(), pid(), boolean()) ::
          {:ok, session()} | {:error, reason :: String.t()}
  def create_session(_url, _pid, _disable_tls_verify?),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Tears down the session. Idempotent.

  Only the session's network task is stopped.
  Don't reuse a closed session.
  """
  @spec close_session(session()) :: :ok
  def close_session(_session),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Opens a broadcast for publishing on the session and creates its hang + MSF catalog tracks.
  """
  @spec create_broadcast_producer(session(), String.t()) ::
          {:ok, broadcast_producer()} | {:error, reason :: String.t()}
  def create_broadcast_producer(_session, _path),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Closes the broadcast: flushes every track's buffered frames,
  finishes the catalog, then aborts the broadcast. Idempotent.

  This is the only graceful shutdown path.
  A broadcast producer that is garbage-collected
  without an explicit close is aborted instead.
  Buffered frames are discarded and consumers observe an error rather than a clean end.
  """
  @spec close_broadcast_producer(broadcast_producer()) :: :ok
  def close_broadcast_producer(_broadcast_producer),
    do: :erlang.nif_error(:nif_not_loaded)

  @typedoc """
  Codec configuration mirroring `hang`'s catalog config,
  built from WebCodecs-style structs (see `ExMoQ.Native.WebCodecs`).
  """
  @type track_format() :: WebCodecs.VideoTrackFormat.t() | WebCodecs.AudioTrackFormat.t()

  @typedoc """
  A full catalog snapshot: every track the broadcast currently advertises, keyed by track name.
  A rendition whose codec the bindings don't model is reported as `:unrecognized`.
  """
  @type renditions() :: %{track() => track_format() | :unrecognized}

  @typedoc """
  Why a subscriber must ignore an advertised data track.

    * `{:mode, mode}`, `{:compression, name}` - a value that the bindings do not know
    * `{:broadcast, path}` - the track is in another broadcast
    * `{:invalid, message}` - the entry is malformed, or its content type and unknown fields
      together have more than 4 KiB
    * `{:section, section}` - the track is in a catalog section that the bindings do not read
    * `{:stream_type, type}` - an MPEG-TS stream that is not KLV, by its PMT stream type
    * `{:track, name}` - the entry refers to a track with a name other than its own
    * `:name_conflict` - more than one entry uses the name

  The texts come from the publisher and have at most 256 bytes.
  """
  @type unsupported_reason() ::
          {:mode, String.t()}
          | {:compression, String.t()}
          | {:broadcast, String.t()}
          | {:invalid, String.t()}
          | {:section, String.t()}
          | {:stream_type, byte()}
          | {:track, String.t()}
          | :name_conflict

  @typedoc """
  The data tracks that the broadcast currently advertises, keyed by track name.
  Holds the first 64 by name.
  """
  @type data_tracks() :: %{
          track() => ExMoQ.DataTrackFormat.t() | {:unsupported, unsupported_reason()}
        }

  @doc """
  Adds a data track to the given broadcast and advertises it in the catalog.
  Values are then sent with `send_data/4`. `remove_track/2` retires it.

  `priority` is the same as in `add_track/6`. `nil` means 90, which sends data ahead of
  audio and video.

  `:invalid_extra` means that the `extra` field is not the text of a JSON object,
  holds a field that `ExMoQ.DataTrackFormat` models, or is too large.

  `:data_tracks_unsupported` means that the broadcast name ends in `.msf`.
  Subscribers of such a broadcast read the MSF catalog, which lists only audio and video,
  so they would never see the track. Use a name with the suffix `.hang` or without a suffix.

  The name of a data track can have at most 4096 bytes. The name `timeline.z` is reserved for
  the timeline of the media tracks, and gives `:track_already_exists`.
  """
  @spec add_data_track(broadcast_producer(), track(), ExMoQ.DataTrackFormat.t(), 0..255 | nil) ::
          :ok
          | {:error,
             :track_already_exists
             | :invalid_extra
             | :data_tracks_unsupported
             | :producer_poisoned
             | (reason :: String.t())}
  def add_data_track(_broadcast_producer, _track, _format, _priority),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Sends one complete value to the data track named `track`.

  `timestamp_ns` is on the same timeline as the timestamps of `send_frame/5`.
  It travels with a resolution of one microsecond.

  A refused value (`:invalid_json`, `:payload_too_large`, `:invalid_timestamp`, `:stream_full`)
  leaves the track intact.
  `:invalid_json` also covers what common readers refuse:
  more than 127 nested levels, and numbers that a 64-bit float cannot hold.
  `:payload_too_large` means more than 4 MiB.
  `:invalid_timestamp` means that the timestamp is negative or is 2^62 or more.
  `:stream_full` means that the log holds 8192 values or 32 MiB, the most that a MoQ group can.
  To continue, remove the track and add one under a new name:
  a relay goes on serving the finished log to subscribers of the old name.
  """
  @spec send_data(broadcast_producer(), track(), non_neg_integer(), binary()) ::
          :ok
          | {:error,
             :unknown_track
             | :kind_mismatch
             | :invalid_json
             | :payload_too_large
             | :invalid_timestamp
             | :stream_full
             | :producer_poisoned
             | (reason :: String.t())}
  def send_data(_broadcast_producer, _track, _timestamp_ns, _payload),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Adds a track of any supported codec to the given broadcast.
  Frames are then sent with `send_frame/5` under the same track name.

  Arguments:
    * `broadcast_producer` - the target broadcast's resource,
      the result of calling `create_broadcast_producer/2`.
    * `track` - name of the track. `timeline.z` is reserved, and gives `:track_already_exists`.
    * `format` - codec format, see `t:track_format/0`.
    * `priority` - the track's delivery priority:
      under congestion, tracks with a higher value are sent first.
      When `nil`, hang's default for the track's media kind is used.
    * `container` - the wire container, see `t:container/0`.
      Stamped into the track's catalog rendition so consumers pick the matching parser.
    * `latency_ns` - how long the track buffers frames
      before writing them to the wire, in nanoseconds (`0` writes each frame immediately).
  """
  @spec add_track(
          broadcast_producer(),
          track(),
          track_format(),
          0..255 | nil,
          container(),
          non_neg_integer()
        ) :: :ok | {:error, :track_already_exists | :producer_poisoned | (reason :: String.t())}
  def add_track(_broadcast_producer, _track, _format, _priority, _container, _latency_ns),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Swaps a live track's format in place.
  The catalog rendition is replaced under the same track name
  and the underlying moq track keeps flowing,
  so consumers observe the change through a catalog update.

  The track's media kind (audio/video) cannot change.
  """
  @spec update_track(broadcast_producer(), track(), track_format()) ::
          :ok
          | {:error,
             :unknown_track | :kind_mismatch | :producer_poisoned | (reason :: String.t())}
  def update_track(_broadcast_producer, _track, _format),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Sends a frame to the broadcast's track named `track`.

  `timestamp_ns` is the presentation timestamp in nanoseconds.

  `keyframe?` must be `true` for IDR frames on video tracks (triggers a new MoQ group).
  For audio tracks pass `true` for every frame.
  """
  @spec send_frame(broadcast_producer(), track(), non_neg_integer(), boolean(), binary()) ::
          :ok
          | :missing_keyframe
          | {:error, :unknown_track | :producer_poisoned | (reason :: String.t())}
  def send_frame(_broadcast_producer, _track, _timestamp_ns, _keyframe?, _data),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Closes the broadcast's track named `track`, removing its rendition from the
  catalog and finishing the underlying moq-lite track. Idempotent.
  """
  @spec remove_track(broadcast_producer(), track()) :: :ok | {:error, :producer_poisoned}
  def remove_track(_broadcast_producer, _track),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Prepares to consume tracks of the broadcast at `path` on the session.

  Multiple broadcast consumers may share one session.
  Each one independently waits for its broadcast to be announced.
  Subscribe to individual tracks with `subscribe_track/4`.

  The catalog format is detected from the broadcast name's filename-style suffix:
    * `.msf`  -> MSF, which has no data tracks
    * `.hang` -> hang
    * default -> hang

  Sends to `pid`:
    * `{:moq_broadcast_ready, path :: String.t()}`
        once the broadcast is announced and its catalog is subscribed
    * `{:moq_broadcast_closed, path :: String.t(), reason :: close_reason()}`
        when the broadcast ends, errors, or the session closes underneath it
    * `{:moq_catalog, path :: String.t(), renditions :: renditions()}`
        with the full catalog snapshot, once the broadcast is announced
        and again on every catalog update.
        Diffing consecutive snapshots is the caller's job:
        a rendition replaced in place arrives as a changed entry
        under the same name, and the wire track of a live subscription keeps flowing.
        Unsubscribing on such a change is also the caller's call to make.
    * `{:moq_data_catalog, path :: String.t(), data_tracks :: data_tracks()}`
        with the advertised data tracks, each time that set changes,
        just before the `:moq_catalog` message of the same update.
        A broadcast that never has data tracks sends none.
        A malformed data entry is reported as unsupported and does not affect the media.
  """
  @spec create_broadcast_consumer(session(), String.t(), pid()) :: {:ok, broadcast_consumer()}
  def create_broadcast_consumer(_session, _path, _pid),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Subscribes to `track` within the broadcast consumed by the given consumer.

  Fails asynchronously for tracks that are not currently announced by the catalog.

  `token` (see `t:token/0`) lets the caller route this track's messages
  to the originating subscription.
  Keep tokens unique across all broadcast consumers reporting to the same pid.
  Don't reuse tokens.

  Sends to the consumer's `pid`:
    * `{:moq_frame, token(), binary(), timestamp_ns :: non_neg_integer() | nil,
      keyframe? :: boolean()}`
        for every received frame.
        A data track sends its decoded values this way, with `keyframe?` always `true`.
        The timestamp is `nil` only for KLV whose time on the wire is zero. `moq import ts`
        writes zero for a PES packet without a PTS while its track has no time yet.
        After that, such a packet gets the time that the track has reached.
        One KLV value holds all the KLV sets of one PES packet.
        The rate of a data track has a limit, see "Rate limit" below.
    * `{:moq_data_dropped, token(), reason :: String.t()}`
        when values of a data track, or parts of a KLV value, cannot be read and are skipped.
        This includes a KLV value that is cut off in transit, or that does not arrive within
        `latency_ns` after its MoQ group started to arrive and newer values came.
        A KLV value of which nothing arrives is not reported.
        Sent once for each run of bad values. The subscription stays live.
        `reason` never contains the value.
    * `{:moq_track_finished, token()}`
        when the wire track finishes
    * `{:moq_track_error, token(), reason :: String.t()}`
        when the subscription fails on the native side
        while the track may still be advertised in the catalog.
        A `:stream` data track fails when it continues in a second MoQ group
        and, if it is compressed, on the first value that cannot be decompressed
        or is larger than `max_payload`.

  ## Rate limit

  A few bytes on the wire can become a large value: a compressed value, or a small change of
  a large JSON document. Thus each data subscription can deliver 4 MiB of decoded values at
  once, and then 1 MiB in each second. Each value counts as its size plus 256 bytes.
  A second limit of the same size is for the work to decode. It also counts values that never
  arrive, because they cannot be read or because a newer value replaced them.

  Above this limit:

    * On a `:snapshot` track, a newer value replaces the value that waits.
      The newest value always arrives.
    * On a `:stream` track, and on a KLV track, the values wait and no value is replaced.
      KLV that waits longer than `latency_ns` can be skipped.

  ## Order of snapshots

  Each group of a `:snapshot` track replaces the group before it. When a newer group arrives,
  the subscription does not wait for the rest of an older one, whatever `latency_ns` is.
  Values that already arrived are still delivered. KLV is different, see below.

  ## Order of KLV

  A KLV set does not replace the set before it. Thus a `:binary` `:snapshot` track with the
  content type `application/smpte336m` also delivers a value that the network delayed.
  The newer values wait for it, but not longer than the `latency_ns` of the subscription.
  A value that arrives even later is delivered out of order.
  A subscription that starts in the middle of a KLV track waits one time for `latency_ns`.
  """
  @spec subscribe_track(broadcast_consumer(), track(), token(), ExMoQ.Subscription.t()) ::
          :ok | {:error, :consumer_closed}
  def subscribe_track(_broadcast_consumer, _track, _token, _parameters),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Cancels the subscription identified by `token`.
  No `{:moq_track_finished, ...}` is sent for a cancelled track. Idempotent.
  """
  @spec unsubscribe_track(broadcast_consumer(), token()) :: :ok
  def unsubscribe_track(_broadcast_consumer, _token),
    do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Tears down a broadcast consumer and all its track subscriptions. Idempotent.

  A broadcast consumer that is garbage-collected without an explicit close
  is aborted instead, and a final `{:moq_broadcast_closed, path, reason}`
  reports `:crashed` rather than a clean `:ended`.
  """
  @spec close_broadcast_consumer(broadcast_consumer()) :: :ok
  def close_broadcast_consumer(_broadcast_consumer), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Watches the broadcasts that the relay announces to the session.

  Paths are relative to the path of the session's connect URL.
  The watch first replays every broadcast that is already announced.

  `token` (see `t:token/0`) tags every message of this watch,
  so the caller can drop the messages of an older watch.

  Sends to `pid`:
    * `{:moq_announced, token(), path :: String.t()}`
        when a broadcast is announced
    * `{:moq_unannounced, token(), path :: String.t()}`
        when a broadcast is retracted.
        When the session drops, every broadcast that it received is retracted,
        and these messages can arrive before `{:moq_disconnected, reason}`.

  A change of route for a broadcast that stays announced sends nothing.
  """
  @spec watch_announced(session(), token(), pid()) :: {:ok, announce_watch()}
  def watch_announced(_session, _token, _pid), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Stops an announce watch. Idempotent.

  Close the watch before the session, so that the session teardown
  sends no `{:moq_unannounced, ...}` messages.
  Messages that are already in the mailbox stay there.
  A watch that is garbage-collected is stopped too.
  """
  @spec close_announce_watch(announce_watch()) :: :ok
  def close_announce_watch(_announce_watch), do: :erlang.nif_error(:nif_not_loaded)
end
