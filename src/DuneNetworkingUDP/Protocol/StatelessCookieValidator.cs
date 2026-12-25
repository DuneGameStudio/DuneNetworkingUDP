using System.Buffers.Binary;
using System.Security.Cryptography;

namespace DuneNetworkingUDP.Protocol;

internal sealed class StatelessCookieValidator
{
    private readonly Lock _lock = new();
    private readonly long _rotationMs;
    private readonly Func<long> _tickProvider;
    private readonly byte[] _currentSecret = new byte[32];
    private readonly byte[] _previousSecret = new byte[32];
    private long _currentBucket;
    private bool _hasPrevious;

    internal StatelessCookieValidator(long rotationMs, Func<long>? tickProvider = null)
    {
        _rotationMs = Math.Max(1_000L, rotationMs);
        _tickProvider = tickProvider ?? (() => Environment.TickCount64);
        _currentBucket = _tickProvider() / _rotationMs;
        RandomNumberGenerator.Fill(_currentSecret);
    }

    internal int WriteChallenge(
        Span<byte> destination,
        ReadOnlySpan<byte> remoteAddressBytes,
        ulong clientNonce,
        ushort negotiatedMaxPayload)
    {
        Span<byte> tag = stackalloc byte[16];
        uint bucket;

        using (_lock.EnterScope())
        {
            long nowBucket = RotateIfNeededLocked();
            bucket = unchecked((uint)nowBucket);
            ComputeTag(_currentSecret, remoteAddressBytes, bucket, clientNonce, negotiatedMaxPayload, tag);
        }

        return UdpHeaderCodec.WriteCookiePacket(
            destination,
            UdpPacketType.CookieChallenge,
            clientNonce,
            bucket,
            negotiatedMaxPayload,
            tag);
    }

    internal bool ValidateCookie(
        ReadOnlySpan<byte> remoteAddressBytes,
        ulong clientNonce,
        uint timeBucket,
        ushort negotiatedMaxPayload,
        ReadOnlySpan<byte> suppliedTag16)
    {
        if (suppliedTag16.Length != 16)
        {
            return false;
        }

        Span<byte> expectedTag = stackalloc byte[16];

        using (_lock.EnterScope())
        {
            long nowBucket = RotateIfNeededLocked();
            uint current = unchecked((uint)nowBucket);
            uint previous = unchecked((uint)(nowBucket - 1));

            byte[]? key = null;
            if (timeBucket == current)
            {
                key = _currentSecret;
            }
            else if (_hasPrevious && timeBucket == previous)
            {
                key = _previousSecret;
            }

            if (key is null)
            {
                return false;
            }

            ComputeTag(key, remoteAddressBytes, timeBucket, clientNonce, negotiatedMaxPayload, expectedTag);
            return CryptographicOperations.FixedTimeEquals(expectedTag, suppliedTag16);
        }
    }

    private long RotateIfNeededLocked()
    {
        long nowBucket = _tickProvider() / _rotationMs;
        if (nowBucket > _currentBucket)
        {
            if (nowBucket == _currentBucket + 1)
            {
                _currentSecret.CopyTo(_previousSecret, 0);
                _hasPrevious = true;
            }
            else
            {
                _hasPrevious = false;
                CryptographicOperations.ZeroMemory(_previousSecret);
            }

            RandomNumberGenerator.Fill(_currentSecret);
            _currentBucket = nowBucket;
        }

        return _currentBucket;
    }

    private static void ComputeTag(
        ReadOnlySpan<byte> key,
        ReadOnlySpan<byte> remoteAddressBytes,
        uint timeBucket,
        ulong clientNonce,
        ushort negotiatedMaxPayload,
        Span<byte> tag16)
    {
        int messageLength = remoteAddressBytes.Length + 4 + 8 + 2;
        Span<byte> message = messageLength <= 128 ? stackalloc byte[messageLength] : new byte[messageLength];
        remoteAddressBytes.CopyTo(message);
        int offset = remoteAddressBytes.Length;
        BinaryPrimitives.WriteUInt32LittleEndian(message[offset..], timeBucket);
        BinaryPrimitives.WriteUInt64LittleEndian(message[(offset + 4)..], clientNonce);
        BinaryPrimitives.WriteUInt16LittleEndian(message[(offset + 12)..], negotiatedMaxPayload);

        Span<byte> fullMac = stackalloc byte[HMACSHA256.HashSizeInBytes];
        bool ok = HMACSHA256.TryHashData(key, message, fullMac, out int written);
        if (!ok || written != HMACSHA256.HashSizeInBytes)
        {
            throw new CryptographicException("HMAC-SHA256 cookie calculation failed.");
        }

        fullMac[..16].CopyTo(tag16);
    }
}
