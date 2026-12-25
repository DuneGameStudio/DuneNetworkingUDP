using System.Runtime.InteropServices;

namespace DuneNetworkingUDP;

/// <summary>
/// 8-byte ABA-safe UDP session identifier. <see cref="Generation"/> equal to 0 is always invalid.
/// </summary>
/// <param name="SlotIndex">Zero-based index in the host session table.</param>
/// <param name="Generation">Monotonic non-zero generation token protecting against slot reuse.</param>
[StructLayout(LayoutKind.Sequential, Size = 8)]
public readonly record struct UdpConnectionHandle(int SlotIndex, uint Generation)
{
    /// <summary>Gets the invalid sentinel handle (<see cref="Generation"/> == 0).</summary>
    public static UdpConnectionHandle Invalid => default;

    /// <summary>Gets a value indicating whether this handle carries a non-zero generation token.</summary>
    public bool IsValid => Generation != 0;
}
