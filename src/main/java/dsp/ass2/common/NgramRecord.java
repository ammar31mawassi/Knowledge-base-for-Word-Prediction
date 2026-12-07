package dsp.ass2.common;

// Represents a single parsed trigram record
public final class NgramRecord {

    public final String w1;
    public final String w2;
    public final String w3;
    public final long count; // Occurrences in this record


    private NgramRecord(String w1, String w2, String w3, long count) {
        this.w1 = w1;
        this.w2 = w2;
        this.w3 = w3;
        this.count = count;
    }

    // Parse an input line - return null if invalid
    public static NgramRecord parse(String line) {

        // Format: trigram, year, occurrences, pages, books.
        String[] fields = line.split("\t");
        if (fields.length < 3) {
            return null;
        }

        // Extract the three words from the first field.
        String[] words = fields[0].split(" ");
        if (words.length != 3) {
            return null;
        }

        // Extract the occurrence count from the third field.
        long count;
        try {
            count = Long.parseLong(fields[2].trim());
        } catch (NumberFormatException e) {
            return null;
        }

        return new NgramRecord(words[0], words[1], words[2], count);
    }
}