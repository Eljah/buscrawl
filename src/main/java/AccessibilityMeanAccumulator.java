import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.zip.*;

/** One departure/day-type checkpoint. The day marker and values commit together. */
public final class AccessibilityMeanAccumulator {
    private static final int MAGIC = 0x414d4131;
    final long[] seconds;
    final int[] counts;
    final Set<String> dates = new TreeSet<>();
    final String fingerprint;

    AccessibilityMeanAccumulator(int size, String fingerprint) {
        seconds = new long[size];
        counts = new int[size];
        this.fingerprint = fingerprint;
    }

    boolean add(String date, double[] values) {
        if (dates.contains(date)) return false;
        if (values.length != seconds.length) throw new IllegalArgumentException("Geometry changed");
        for (int i = 0; i < values.length; i++) {
            if (Double.isFinite(values[i]) && values[i] >= 0) {
                seconds[i] = Math.addExact(seconds[i], Math.round(values[i]));
                counts[i] = Math.addExact(counts[i], 1);
            }
        }
        dates.add(date);
        return true;
    }

    double[] minutes() {
        double[] result = new double[seconds.length];
        for (int i = 0; i < result.length; i++)
            result[i] = counts[i] == 0 ? Double.NaN : seconds[i] / (60.0 * counts[i]);
        return result;
    }

    void save(Path path) throws IOException {
        Files.createDirectories(path.getParent());
        Path temp = path.resolveSibling(path.getFileName() + ".tmp");
        try (FileOutputStream file = new FileOutputStream(temp.toFile());
             GZIPOutputStream gzip = new GZIPOutputStream(file);
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(gzip))) {
            out.writeInt(MAGIC);
            out.writeUTF(fingerprint);
            out.writeInt(seconds.length);
            out.writeInt(dates.size());
            for (String date : dates) out.writeUTF(date);
            for (int i = 0; i < seconds.length; i++) { out.writeLong(seconds[i]); out.writeInt(counts[i]); }
            out.flush(); gzip.finish(); file.getFD().sync();
        }
        Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        if (File.separatorChar == '/') {
            try (java.nio.channels.FileChannel directory = java.nio.channels.FileChannel.open(path.getParent(), StandardOpenOption.READ)) {
                directory.force(true);
            }
        }
    }

    static AccessibilityMeanAccumulator load(Path path, int size, String fingerprint) throws IOException {
        if (!Files.exists(path)) return new AccessibilityMeanAccumulator(size, fingerprint);
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new GZIPInputStream(Files.newInputStream(path))))) {
            if (in.readInt() != MAGIC || !in.readUTF().equals(fingerprint) || in.readInt() != size)
                throw new IOException("Checkpoint geometry/source configuration changed: " + path);
            AccessibilityMeanAccumulator state = new AccessibilityMeanAccumulator(size, fingerprint);
            int days = in.readInt();
            if (days < 0 || days > 100000) throw new IOException("Invalid checkpoint date count");
            for (int d = 0; d < days; d++) state.dates.add(in.readUTF());
            for (int i = 0; i < size; i++) { state.seconds[i] = in.readLong(); state.counts[i] = in.readInt(); }
            if (in.read() != -1) throw new IOException("Unexpected checkpoint trailer");
            return state;
        }
    }
}
