defmodule IotGateway.Protocol do
  @moduledoc """
  Length-prefixed binary framing over TCP.

  Wire format (each message):
    ┌─────────────┬──────────────────────────────┐
    │ 4 bytes BE  │  N bytes UTF-8 JSON payload   │
    │  (uint32)   │                               │
    └─────────────┴──────────────────────────────┘

  Outbound helpers encode an Elixir map → JSON → framed binary.
  Inbound parsing is handled by :gen_tcp packet: 4 option, which
  strips the 4-byte header and delivers only the payload.

  Message types (inbound from device):
    %{"type" => "auth",    "device_id" => "…", "token" => "…"}
    %{"type" => "reading", "sensor" => "…", "value" => float, "ts" => integer}
    %{"type" => "ping"}

  Message types (outbound to device):
    %{"type" => "auth_ok",    "device_id" => "…"}
    %{"type" => "auth_error", "reason" => "…"}
    %{"type" => "pong"}
    %{"type" => "ack",        "sensor" => "…"}
    %{"type" => "alert",      "level" => "warn"|"crit", "message" => "…"}
  """

  @doc "Encode a map to a length-prefixed JSON frame."
  @spec encode(map()) :: binary()
  def encode(msg) do
    payload = Jason.encode!(msg)
    size = byte_size(payload)
    <<size::unsigned-big-integer-32, payload::binary>>
  end

  @doc "Decode a raw JSON payload (header already stripped by :gen_tcp)."
  @spec decode(binary()) :: {:ok, map()} | {:error, term()}
  def decode(payload) do
    case Jason.decode(payload) do
      {:ok, map} when is_map(map) -> {:ok, map}
      {:ok, _other} -> {:error, :not_a_map}
      {:error, _} = err -> err
    end
  end

  @doc "Validate a device token. In production this would hit a DB/cache."
  @spec valid_token?(device_id :: String.t(), token :: String.t()) :: boolean()
  def valid_token?(device_id, token) do
    # Stub: accept any non-empty token matching the device_id prefix.
    # Replace with a real lookup (ETS, DB, Vault).
    String.length(device_id) > 0 and String.starts_with?(token, device_id)
  end
end
