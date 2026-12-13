using System.Text;

namespace Relayer;

// A worker probes repeatedly between membership changes. Reuse the native table input until
// the coordinator changes its assignment in place. An empty assignment needs no connection.
internal sealed class OrderedLaneList(bool xml)
{
    private bool[] _previous = [];
    private string? _value;

    internal string? Get(bool[] assigned)
    {
        if (assigned.AsSpan().SequenceEqual(_previous))
        {
            return _value;
        }

        var first = Array.IndexOf(assigned, true);
        string? value = null;

        if (first >= 0)
        {
            var list = new StringBuilder(xml ? "<l>" : "[");

            for (var lane = first; lane < assigned.Length; lane++)
            {
                if (!assigned[lane])
                {
                    continue;
                }

                if (lane != first)
                {
                    list.Append(xml ? "</l><l>" : ",");
                }

                list.Append(lane);
            }

            value = list.Append(xml ? "</l>" : "]").ToString();
        }

        if (_previous.Length != assigned.Length)
        {
            _previous = new bool[assigned.Length];
        }

        assigned.CopyTo(_previous, 0);
        _value = value;
        return value;
    }
}
