package dsp.ass2.common;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;
import java.util.Locale;

// Stop-word filtering for both Pairs and Stripes
public final class StopWords {

    // O(1) average lookup
    private final Set<String> words = new HashSet<>();

    // Load stop words once per mapper in setup()
    public StopWords() throws IOException {

        // Read the file from the JAR's resources
        InputStream in = StopWords.class.getResourceAsStream("/eng-stopwords.txt");

        if (in == null) {
            throw new IOException("eng-stopwords.txt not found in jar");
        }

        // Read line by line and close the stream automatically
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;

            while ((line = reader.readLine()) != null) {
                // Normalize case and remove surrounding whitespace
                String w = line.trim().toLowerCase(Locale.ROOT);

                if (!w.isEmpty()) {
                    words.add(w);
                }
            }
        }
    }


    // Reject the trigram if any word is a stop word
    public boolean containsStopWord(String w1, String w2, String w3) {
        return isStopWord(w1) || isStopWord(w2) || isStopWord(w3);
    }

    // Case-insensitive lookup
    private boolean isStopWord(String w) {
        return words.contains(w.toLowerCase(Locale.ROOT));
    }
}