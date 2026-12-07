package dsp.ass2.common;

// Assigns each input record to one of the two corpus parts (D4)
public final class CorpusSplit {

    // Prevent instantiation: static utility class.
    private CorpusSplit() { }

    // Even row numbers -> part 0, odd row numbers -> part 1.
    public static int partOf(long rowNumber) {
        return (int) (rowNumber % 2);
    }
}