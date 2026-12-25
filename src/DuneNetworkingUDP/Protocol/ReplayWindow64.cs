namespace DuneNetworkingUDP.Protocol;

/// <summary>
/// Per-session wrap-safe sequence tracker providing independent filtering for
/// <see cref="UdpDeliveryMode.UnreliableSequenced"/> and <see cref="UdpDeliveryMode.Unreliable"/>.
/// Callers must serialize access per session.
/// </summary>
internal struct ReplayWindow64
{
    private uint _highestSequenced;
    private bool _hasSequenced;

    private uint _replayHead;
    private ulong _replayBitmap;
    private bool _hasUnreliable;

    internal void Reset()
    {
        _highestSequenced = 0;
        _hasSequenced = false;
        _replayHead = 0;
        _replayBitmap = 0;
        _hasUnreliable = false;
    }

    internal bool TryAcceptSequenced(uint seq)
    {
        if (!_hasSequenced)
        {
            _hasSequenced = true;
            _highestSequenced = seq;
            return true;
        }

        int delta = unchecked((int)(seq - _highestSequenced));
        if (delta <= 0)
        {
            return false;
        }

        _highestSequenced = seq;
        return true;
    }

    internal bool TryAcceptUnreliable(uint seq)
    {
        if (!_hasUnreliable)
        {
            _hasUnreliable = true;
            _replayHead = seq;
            _replayBitmap = 1UL;
            return true;
        }

        int delta = unchecked((int)(seq - _replayHead));
        if (delta > 0)
        {
            _replayBitmap = delta >= 64 ? 1UL : (_replayBitmap << delta) | 1UL;
            _replayHead = seq;
            return true;
        }

        uint age = unchecked((uint)-delta);
        if (age >= 64U)
        {
            return false;
        }

        ulong mask = 1UL << (int)age;
        if ((_replayBitmap & mask) != 0)
        {
            return false;
        }

        _replayBitmap |= mask;
        return true;
    }
}
