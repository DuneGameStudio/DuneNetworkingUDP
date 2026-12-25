using DuneNetworkingUDP.Protocol;

namespace DuneNetworkingUDP.Tests.Protocol;

public sealed class ReplayWindow64Tests
{
    [Fact]
    public void Sequenced_Drops_Duplicates_And_Older_And_Wraps_Cleanly()
    {
        ReplayWindow64 window = default;
        Assert.True(window.TryAcceptSequenced(10));
        Assert.False(window.TryAcceptSequenced(10));
        Assert.False(window.TryAcceptSequenced(9));
        Assert.True(window.TryAcceptSequenced(12));
        Assert.False(window.TryAcceptSequenced(11));

        // Rollover across uint.MaxValue -> 0.
        ReplayWindow64 wrap = default;
        Assert.True(wrap.TryAcceptSequenced(uint.MaxValue - 2));
        Assert.True(wrap.TryAcceptSequenced(uint.MaxValue));
        Assert.False(wrap.TryAcceptSequenced(uint.MaxValue - 1));
        Assert.True(wrap.TryAcceptSequenced(0));
        Assert.False(wrap.TryAcceptSequenced(uint.MaxValue));
        Assert.True(wrap.TryAcceptSequenced(5));
    }

    [Fact]
    public void Unreliable_Accepts_OutOfOrder_Within_64_And_Drops_Duplicates_And_TooOld()
    {
        ReplayWindow64 window = default;
        Assert.True(window.TryAcceptUnreliable(100));
        Assert.False(window.TryAcceptUnreliable(100)); // Duplicate head.
        Assert.True(window.TryAcceptUnreliable(37));   // Age = 63 (boundary).
        Assert.False(window.TryAcceptUnreliable(37));  // Duplicate boundary.
        Assert.False(window.TryAcceptUnreliable(36));  // Age = 64 (too old).
        Assert.True(window.TryAcceptUnreliable(99));
        Assert.False(window.TryAcceptUnreliable(99));

        // Large jump >= 64 resets stale bits cleanly.
        Assert.True(window.TryAcceptUnreliable(200));
        Assert.False(window.TryAcceptUnreliable(136)); // Age 64.
        Assert.True(window.TryAcceptUnreliable(137));  // Age 63.
        Assert.False(window.TryAcceptUnreliable(100));
    }

    [Fact]
    public void Unreliable_Wraps_Across_UInt32_Max()
    {
        ReplayWindow64 window = default;
        Assert.True(window.TryAcceptUnreliable(uint.MaxValue - 1));
        Assert.True(window.TryAcceptUnreliable(2));
        Assert.True(window.TryAcceptUnreliable(0));
        Assert.True(window.TryAcceptUnreliable(uint.MaxValue));
        Assert.False(window.TryAcceptUnreliable(uint.MaxValue));
        Assert.False(window.TryAcceptUnreliable(0));
    }

    [Fact]
    public void Unreliable_Fuzz_Matches_Reference_Oracle()
    {
        var rng = new Random(1337);
        ReplayWindow64 window = default;
        var seen = new HashSet<uint>();
        uint head = 0;
        bool initialized = false;

        for (int i = 0; i < 200_000; i++)
        {
            int step = rng.Next(-70, 90);
            uint seq = initialized ? unchecked((uint)((long)head + step)) : 0xFFFF_FFF0U;
            bool expected;

            if (!initialized)
            {
                initialized = true;
                head = seq;
                seen.Add(seq);
                expected = true;
            }
            else
            {
                int delta = unchecked((int)(seq - head));
                if (delta > 0)
                {
                    head = seq;
                    seen.Add(seq);
                    expected = true;
                }
                else if (-delta >= 64)
                {
                    expected = false;
                }
                else
                {
                    expected = seen.Add(seq);
                }
            }

            Assert.Equal(expected, window.TryAcceptUnreliable(seq));
        }
    }

    [Fact]
    public void Modes_Track_Independent_Sequence_Spaces()
    {
        ReplayWindow64 window = default;
        Assert.True(window.TryAcceptSequenced(50));
        Assert.True(window.TryAcceptUnreliable(1));
        Assert.False(window.TryAcceptSequenced(1));
        Assert.True(window.TryAcceptUnreliable(2));
    }

    [Fact]
    public void Unreliable_ExactIntMinValueDelta_ReturnsFalseWithoutOverflow()
    {
        ReplayWindow64 window = default;
        Assert.True(window.TryAcceptUnreliable(0x8000_0000U));
        // unchecked((int)(0U - 0x8000_0000U)) == int.MinValue -> must be rejected safely without signed negation overflow.
        Assert.False(window.TryAcceptUnreliable(0U));
        Assert.True(window.TryAcceptUnreliable(0x8000_0001U));
    }
}
