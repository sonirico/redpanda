<p align="center">
  <img src="docs/redpawn/mark.png" width="180" alt="Redpawn mark: a red pawn pressed like a rubber stamp">
</p>

# Redpawn

Streaming for the rank and file.

Redpawn is a Kafka API compatible streaming platform written in C++, with
one thread per core and no JVM.

**Notice.** A fork of Redpanda. Not affiliated with Redpanda Data.

The upstream repository, https://github.com/redpanda-data/redpanda, is
archived and read-only. Redpawn continues from its `dev` branch.

## What the fork adds

A key index per partition. A compacted topic that opts in can be read by
key over HTTP, without scanning the log:

```
GET /kv/{topic}/{key}[?partition=N]
```

The endpoint is served by Pandaproxy. It returns the value of the latest
record with that key.

The index is off by default. To use it:

1. Set the cluster property `kv_index_enabled` to `true` and restart.
2. Set the topic property `redpanda.kv.index.enabled` to `true` on a topic
   whose `cleanup.policy` includes `compact`.

Status: proof of concept. The design, the status codes and the known
limits are in [docs/rfcs/20260817_topic_key_index.md](docs/rfcs/20260817_topic_key_index.md).

## Names

Only the project is renamed. The binaries, packages and configuration
properties keep the Redpanda names, such as `redpanda` and `rpk`.

## Build

```bash
sudo ./bazel/install-deps.sh
bazel build //...
bazel test //...
```

Bazel must be [Bazelisk](https://github.com/bazelbuild/bazelisk).

## License

The code keeps the upstream licenses. See [licenses/](licenses/README.md).
