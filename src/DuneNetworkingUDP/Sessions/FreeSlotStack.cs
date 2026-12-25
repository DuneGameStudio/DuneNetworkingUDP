namespace DuneNetworkingUDP.Sessions;

internal sealed class FreeSlotStack
{
    private readonly Lock _lock = new();
    private readonly int[] _slots;
    private int _top;

    internal FreeSlotStack(int capacity)
    {
        _slots = new int[capacity];
        _top = capacity;
        for (int i = 0; i < capacity; i++)
        {
            _slots[i] = capacity - 1 - i;
        }
    }

    internal int FreeCount
    {
        get
        {
            using (_lock.EnterScope())
            {
                return _top;
            }
        }
    }

    internal bool TryPop(out int slotIndex)
    {
        using (_lock.EnterScope())
        {
            if (_top == 0)
            {
                slotIndex = -1;
                return false;
            }

            slotIndex = _slots[--_top];
            return true;
        }
    }

    internal void Push(int slotIndex)
    {
        using (_lock.EnterScope())
        {
            _slots[_top++] = slotIndex;
        }
    }
}
