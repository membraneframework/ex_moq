# ExMoQ

[![Hex.pm](https://img.shields.io/hexpm/v/ex_moq.svg)](https://hex.pm/packages/ex_moq)
[![API Docs](https://img.shields.io/badge/api-docs-yellow.svg?style=flat)](https://hexdocs.pm/ex_moq)

Rustler bindings for [moq-dev](https://github.com/moq-dev/moq)'s native MoQ implementation.

## Installation

The package can be installed by adding `ex_moq` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:ex_moq, "~> 0.4.0"}
  ]
end
```

Building requires a Rust toolchain (the NIFs are compiled by [rustler](https://hex.pm/packages/rustler))

## Usage

For a simple example streaming and receiving frames, see [examples/publish_and_subscribe.livemd](examples/publish_and_subscribe.livemd)

### Data tracks

A broadcast can carry application data next to its audio and video,
for example the position of a drone. The hang catalog lists it in its `json` and `binary` sections.

To publish, add a data track and send complete values.
The timestamp is on the timeline of the media frames:

```elixir
alias ExMoQ.{DataTrackFormat, Native, Subscription}

format = %DataTrackFormat{
  kind: :json,
  mode: :snapshot,
  content_type: "https://geojson.org/schema/Feature.json"
}

:ok = Native.add_data_track(producer, "gps.json", format, nil)
:ok = Native.send_data(producer, "gps.json", timestamp_ns, geojson)
```

A broadcast consumer reports the data tracks apart from the media,
and a subscription delivers decoded values:

```elixir
receive do
  {:moq_data_catalog, _path, %{"gps.json" => %DataTrackFormat{}}} ->
    :ok = Native.subscribe_track(consumer, "gps.json", token, %Subscription{max_payload: 65_536})
end

receive do
  {:moq_frame, ^token, geojson, timestamp_ns, true} -> {geojson, timestamp_ns}
end
```

KLV metadata that `moq import ts` publishes from an MPEG-TS source arrives as a `:binary` track
with the content type `application/smpte336m`.

A data subscription delivers 4 MiB of decoded values at once, and then 1 MiB in each second.
Above this rate, a `:snapshot` track skips to its newest value, and a log or a KLV track waits.

Use the `:snapshot` mode for a value that repeats, such as a position.
A `:stream` track is a log that holds at most 8192 values or 32 MiB.
See `ExMoQ.DataTrackFormat` and `ExMoQ.Native` for the details.

A broadcast whose name ends in `.msf` cannot have data tracks, because the MSF catalog lists only
audio and video. `add_data_track/4` returns `{:error, :data_tracks_unsupported}` for it.

## Copyright and License

Copyright 2026, [Software Mansion](https://swmansion.com/?utm_source=git&utm_medium=readme&utm_campaign=ex_moq)

[![Software Mansion](https://logo.swmansion.com/logo?color=white&variant=desktop&width=200&tag=membrane-github)](https://swmansion.com/?utm_source=git&utm_medium=readme&utm_campaign=ex_moq)

Licensed under the [Apache License, Version 2.0](LICENSE)
