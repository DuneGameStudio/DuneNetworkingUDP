using System.Buffers.Binary;
using System.Numerics;

namespace DuneNetworkingUDP.Protocol;

/// <summary>
/// Fixed-capacity 4-way set-associative cache deduplicating retried Hello / HelloWithCookie packets
/// when an Accept datagram was dropped. Provides O(1) lookup, zero steady-state allocations, and
/// exact address-byte matching.
/// </summary>
internal sealed class RecentAcceptRing
{
    private const int Ways = 4;
    private const int MaxAddressBytes = 32;

    private readonly Lock _lock = new();
    private readonly Entry[] _entries;
    private readonly int _setMask;

    internal RecentAcceptRing(int capacity = 256)
    {
        int clamped = Math.Clamp(capacity, 256, 4_096);
        int pow2 = (int)BitOperations.RoundUpToPowerOf2((uint)clamped);
        int setCount = pow2 / Ways;
        _entries = new Entry[pow2];
        _setMask = setCount - 1;
    }

    internal int Capacity => _entries.Length;

    internal bool TryFind(
        ReadOnlySpan<byte> addressBytes,
        ulong clientNonce,
        long nowTicks,
        out ulong sessionId,
        out ushort negotiatedMaxPayload,
        out int slotIndex,
        out uint generation)
    {
        if (addressBytes.Length > MaxAddressBytes)
        {
            sessionId = 0;
            negotiatedMaxPayload = 0;
            slotIndex = 0;
            generation = 0;
            return false;
        }

        PackAddress(addressBytes, out ulong a0, out ulong a1, out ulong a2, out ulong a3);
        byte addrLen = (byte)addressBytes.Length;
        int setStart = (ComputeSetHash(a0, a1, a2, a3, addrLen, clientNonce) & _setMask) * Ways;

        using (_lock.EnterScope())
        {
            for (int i = 0; i < Ways; i++)
            {
                ref readonly Entry e = ref _entries[setStart + i];
                if (e.SessionId != 0 &&
                    e.ClientNonce == clientNonce &&
                    e.AddressLen == addrLen &&
                    e.A0 == a0 && e.A1 == a1 && e.A2 == a2 && e.A3 == a3 &&
                    nowTicks - e.ExpiresTicks < 0)
                {
                    sessionId = e.SessionId;
                    negotiatedMaxPayload = e.NegotiatedMaxPayload;
                    slotIndex = e.SlotIndex;
                    generation = e.Generation;
                    return true;
                }
            }
        }

        sessionId = 0;
        negotiatedMaxPayload = 0;
        slotIndex = 0;
        generation = 0;
        return false;
    }

    internal void Record(
        ReadOnlySpan<byte> addressBytes,
        ulong clientNonce,
        ulong sessionId,
        ushort negotiatedMaxPayload,
        int slotIndex,
        uint generation,
        long nowTicks,
        long expiresTicks)
    {
        if (addressBytes.Length > MaxAddressBytes)
        {
            return;
        }

        PackAddress(addressBytes, out ulong a0, out ulong a1, out ulong a2, out ulong a3);
        byte addrLen = (byte)addressBytes.Length;
        int setStart = (ComputeSetHash(a0, a1, a2, a3, addrLen, clientNonce) & _setMask) * Ways;

        var entry = new Entry(
            a0, a1, a2, a3,
            addrLen,
            clientNonce,
            sessionId,
            negotiatedMaxPayload,
            slotIndex,
            generation,
            expiresTicks);

        using (_lock.EnterScope())
        {
            int targetIdx = setStart;
            long oldestExpires = long.MaxValue;
            int oldestIdx = setStart;
            bool foundReusable = false;

            for (int i = 0; i < Ways; i++)
            {
                int idx = setStart + i;
                ref readonly Entry existing = ref _entries[idx];

                // Update identical key in place.
                if (existing.SessionId != 0 &&
                    existing.ClientNonce == clientNonce &&
                    existing.AddressLen == addrLen &&
                    existing.A0 == a0 && existing.A1 == a1 && existing.A2 == a2 && existing.A3 == a3)
                {
                    _entries[idx] = entry;
                    return;
                }

                // Prefer an empty or expired slot before evicting a live entry.
                if (!foundReusable && (existing.SessionId == 0 || nowTicks - existing.ExpiresTicks >= 0))
                {
                    targetIdx = idx;
                    foundReusable = true;
                }
                else if (!foundReusable && existing.ExpiresTicks < oldestExpires)
                {
                    oldestExpires = existing.ExpiresTicks;
                    oldestIdx = idx;
                }
            }

            _entries[foundReusable ? targetIdx : oldestIdx] = entry;
        }
    }

    private static int ComputeSetHash(ulong a0, ulong a1, ulong a2, ulong a3, byte addrLen, ulong clientNonce)
    {
        ulong z = clientNonce ^ a0 ^ BitOperations.RotateLeft(a1, 13) ^ BitOperations.RotateLeft(a2, 29) ^ BitOperations.RotateLeft(a3, 47) ^ addrLen;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        z ^= z >> 31;
        return (int)(z & 0x7FFF_FFFFUL);
    }

    private static void PackAddress(
        ReadOnlySpan<byte> addressBytes,
        out ulong a0,
        out ulong a1,
        out ulong a2,
        out ulong a3)
    {
        Span<byte> padded = stackalloc byte[MaxAddressBytes];
        padded.Clear();
        addressBytes.CopyTo(padded);
        a0 = BinaryPrimitives.ReadUInt64LittleEndian(padded);
        a1 = BinaryPrimitives.ReadUInt64LittleEndian(padded[8..]);
        a2 = BinaryPrimitives.ReadUInt64LittleEndian(padded[16..]);
        a3 = BinaryPrimitives.ReadUInt64LittleEndian(padded[24..]);
    }

    private readonly struct Entry(
        ulong a0,
        ulong a1,
        ulong a2,
        ulong a3,
        byte addressLen,
        ulong clientNonce,
        ulong sessionId,
        ushort negotiatedMaxPayload,
        int slotIndex,
        uint generation,
        long expiresTicks)
    {
        public readonly ulong A0 = a0;
        public readonly ulong A1 = a1;
        public readonly ulong A2 = a2;
        public readonly ulong A3 = a3;
        public readonly byte AddressLen = addressLen;
        public readonly ulong ClientNonce = clientNonce;
        public readonly ulong SessionId = sessionId;
        public readonly ushort NegotiatedMaxPayload = negotiatedMaxPayload;
        public readonly int SlotIndex = slotIndex;
        public readonly uint Generation = generation;
        public readonly long ExpiresTicks = expiresTicks;
    }
}
