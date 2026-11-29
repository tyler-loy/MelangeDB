namespace MelangeDB.AzureProbe;

/// <summary>Latency samples in milliseconds, and their percentiles.</summary>
internal sealed class Samples
{
    private readonly List<double> _values = [];
    private bool _sorted;

    public int Count => _values.Count;

    public void Add(double milliseconds)
    {
        _values.Add(milliseconds);
        _sorted = false;
    }

    public void Add(Samples other)
    {
        _values.AddRange(other._values);
        _sorted = false;
    }

    /// <summary>Nearest-rank percentile; NaN when there are no samples.</summary>
    public double Percentile(double percent)
    {
        if (_values.Count == 0)
            return double.NaN;
        Sort();
        var rank = (int)Math.Ceiling(percent / 100.0 * _values.Count) - 1;
        return _values[Math.Clamp(rank, 0, _values.Count - 1)];
    }

    public double Max => Percentile(100);

    private void Sort()
    {
        if (_sorted)
            return;
        _values.Sort();
        _sorted = true;
    }
}
