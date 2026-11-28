namespace MelangeDB.Compat;

/// <summary>
/// The suite's waits, dilated on slow machines by <c>MELANGE_TEST_TIME_SCALE</c>, the knob the
/// integration tests already read (docs/RELEASING.md, CI). A wait is how long the suite gives a
/// cluster to settle; the condition it waits for never changes.
/// </summary>
internal static class Waits
{
    private static readonly double Scale =
        double.TryParse(Environment.GetEnvironmentVariable("MELANGE_TEST_TIME_SCALE"), System.Globalization.CultureInfo.InvariantCulture, out var scale) && scale >= 1
            ? scale
            : 1;

    public static TimeSpan Seconds(double seconds) => TimeSpan.FromSeconds(seconds * Scale);
}
