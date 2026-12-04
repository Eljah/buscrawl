import java.nio.file.*;

public class AccessibilityMeanAccumulatorCheck {
    public static void main(String[] args) throws Exception {
        Path root = Files.createTempDirectory("accessibility-mean-test");
        Path file = root.resolve("state.gz");
        try {
            AccessibilityMeanAccumulator state = new AccessibilityMeanAccumulator(3, "geometry-1");
            state.add("2026-06-05", new double[]{600, Double.POSITIVE_INFINITY, 54000});
            state.save(file);
            state = AccessibilityMeanAccumulator.load(file, 3, "geometry-1");
            if (state.add("2026-06-05", new double[]{0, 0, 0})) throw new AssertionError("double counted date");
            state.add("2026-06-08", new double[]{1200, 1800, 6000});
            double[] mean = state.minutes();
            if (mean[0] != 15 || mean[1] != 30 || mean[2] != 500)
                throw new AssertionError("Missing data or pre-average clipping corrupted mean");
            state.save(file);
            if (AccessibilityMeanAccumulator.load(file, 3, "geometry-1").dates.size() != 2)
                throw new AssertionError("Date checkpoint not persisted");
            boolean rejected = false;
            try { AccessibilityMeanAccumulator.load(file, 3, "different"); }
            catch (java.io.IOException expected) { rejected = true; }
            if (!rejected) throw new AssertionError("Changed geometry accepted");
            Files.write(file, new byte[]{1, 2, 3});
            rejected = false;
            try { AccessibilityMeanAccumulator.load(file, 3, "geometry-1"); }
            catch (java.io.IOException expected) { rejected = true; }
            if (!rejected) throw new AssertionError("Corrupt checkpoint accepted");
            System.out.println("Mean accumulator: restart idempotence, missing values, unclipped mean, fingerprint and corruption checks passed");
        } finally { Files.deleteIfExists(file); Files.delete(root); }
    }
}
