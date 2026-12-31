defmodule ExMoQ.DataTrackFormat do
  @moduledoc """
  Describes a data track: application data that a broadcast carries next to its media.

  Mirrors an entry of the `json` or `binary` section of the hang catalog,
  without the `bitrate`, `jitter` and `delay` estimates, which a publisher revises at any time.
  KLV from the `mpegts` section is presented as a `:binary` `:snapshot` track
  with the content type `application/smpte336m`.

    * `kind` - `:json` (every value is a JSON document) or `:binary` (opaque values).
    * `mode` - `:snapshot` (a new value replaces the previous one, but not on a KLV track) or
      `:stream` (an append log; every value counts).
      A log lives in one MoQ group, which holds at most 8192 values or 32 MiB.
      Prefer `:snapshot` for values that repeat for as long as the broadcast lives.
    * `compression` - `:deflate` or `nil`. The bindings compress and decompress.
    * `content_type` - the catalog's `schema` of a `:json` track, or `mime` of a `:binary` track.
    * `extra` - the catalog fields that the bindings do not know, as the text of a JSON object.
      It must not hold `mode`, `compression`, `schema`, `mime`, `broadcast`, `track`,
      `bitrate`, `jitter` or `delay`.

  `content_type` and `extra` together can have at most 4 KiB.

  ## The text of a JSON snapshot

  On a `:json` `:snapshot` track the subscriber does not always get the exact text that was sent.
  Other publishers can send a document as a full value and patches of it,
  so the consumer parses each document and prints it again:

    * White space, the order of the object members and the form of a number or string can change.
    * If an object has members with the same name, only the last one stays.
    * An integer that does not fit in 64 bits becomes a float, and a float keeps
      only the digits that 64 bits can hold. Send such a number as a string.

  If the exact bytes are important, for example for a signature, use a `:binary` track
  with the content type `application/json`. A `:json` `:stream` track also keeps the bytes.
  """

  @type t :: %__MODULE__{
          kind: :json | :binary,
          mode: :snapshot | :stream,
          compression: :deflate | nil,
          content_type: String.t() | nil,
          extra: String.t()
        }

  @enforce_keys [:kind, :mode]
  defstruct [
    :kind,
    :mode,
    :compression,
    :content_type,
    extra: "{}"
  ]
end
