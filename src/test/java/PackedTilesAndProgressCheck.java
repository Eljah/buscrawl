import java.nio.file.*;
import java.util.*;
import java.util.zip.*;
public class PackedTilesAndProgressCheck {
    public static void main(String[] args) throws Exception {
        Path root=Files.createTempDirectory("packed-tiles-check");
        try {
            Path file=root.resolve(".packed/accessibility-v4-render-cache/tasma/2026-06-21.zip");
            Files.createDirectories(file.getParent());
            try(ZipOutputStream z=new ZipOutputStream(Files.newOutputStream(file))) {
                z.putNextEntry(new ZipEntry("2026-06-21-0800/total/11/1/2.png")); z.write(new byte[]{1,2,3}); z.closeEntry();
            }
            if(!Arrays.equals(PackedTileStore.read(root,"accessibility-v4-render-cache/tasma/2026-06-21-0800/total/11/1/2.png"),new byte[]{1,2,3}))throw new AssertionError("Daily tile");
            if(PackedTileStore.read(root,"accessibility-v4-render-cache/tasma/2026-06-21-0800/walk/11/1/2.png")!=null)throw new AssertionError("Missing tile");
            if(PackedTileStore.read(root,"../secret.png")!=null)throw new AssertionError("Traversal");
            file=root.resolve(".packed/accessibility-aggregates/tasma/month/2026-06.zip");Files.createDirectories(file.getParent());
            try(ZipOutputStream z=new ZipOutputStream(Files.newOutputStream(file))) {
                z.putNextEntry(new ZipEntry("weekday-1/0800/total-normalized/11/1/2.png"));z.write(9);z.closeEntry();
            }
            if(PackedTileStore.read(root,"accessibility-aggregates/tasma/month/2026-06/weekday-1/0800/total-normalized/11/1/2.png")[0]!=9)throw new AssertionError("Monthly tile");
            Files.writeString(root.resolve("catalog.json"),"{\"origins\":[{\"slug\":\"stop-1\",\"label\":\"One\"},{\"slug\":\"stop-2\",\"label\":\"Two\"}]}");
            Files.writeString(root.resolve("sources.json"),"{\"2026-06-04\":\"x\",\"2026-06-05\":\"y\"}");
            Files.writeString(root.resolve("status.json"),"{\"origin\":\"stop-1\",\"date\":\"2026-06-05\",\"minute\":15,\"status\":\"calculating\"}");
            Files.createDirectories(root.resolve("work/stop-1"));Files.writeString(root.resolve("work/stop-1/2026-06-04.done"),"x");
            Map<String,Object> p=AccessibilityProgress.calculate(root);
            if(!p.get("completedSlices").equals(98)||!p.get("totalSlices").equals(192)||!p.get("publishedOrigins").equals(0))throw new AssertionError(p);
            Files.writeString(root.resolve("work/stop-1/2026-06-05.done"),"x");
            if(!AccessibilityProgress.calculate(root).get("completedSlices").equals(192))throw new AssertionError("Double counted date");
            Files.writeString(root.resolve("stop-2.json"),"{}");
            if(!AccessibilityProgress.calculate(root).get("publishedOrigins").equals(0))throw new AssertionError("Missing ZIP");
            Files.write(root.resolve("stop-2.zip"),new byte[]{1});
            if(!AccessibilityProgress.calculate(root).get("publishedOrigins").equals(1))throw new AssertionError("Published count");
            System.out.println("Packed daily/monthly tiles, missing paths, progress and publication checks passed");
        } finally {
            PackedTileStore.closeAll();
            try(var paths=Files.walk(root)){for(Path p:(Iterable<Path>)paths.sorted(Comparator.reverseOrder())::iterator)Files.delete(p);}
        }
    }
}
