import java.net.*;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Load {
    static final String base="http://127.0.0.1:8080";
    static final HttpClient client=HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(3)).build();

    static HttpResponse<String> call(String path, boolean post) throws Exception {
        var builder=HttpRequest.newBuilder(URI.create(base+path)).timeout(Duration.ofSeconds(8));
        if (post) builder.POST(HttpRequest.BodyPublishers.noBody());
        return client.send(builder.build(),HttpResponse.BodyHandlers.ofString());
    }

    public static void main(String[] args) throws Exception {
        if(args.length<3 || !Set.of("read","buy","repeat").contains(args[0]))
            throw new IllegalArgumentException("java Load.java read|buy|repeat requests threads [firstBuyer]");
        int n=Integer.parseInt(args[1]), threads=Integer.parseInt(args[2]);
        long first=args.length>3?Long.parseLong(args[3]):10000;
        boolean post=!args[0].equals("read");
        var codes=new ConcurrentSkipListMap<Integer,LongAdder>();
        var receipts=ConcurrentHashMap.<String>newKeySet();
        long[] times=new long[n];
        for(int i=0;i<20;i++) {
            if(call("/events/1",false).statusCode()!=200) throw new IllegalStateException("Warmup failed");
        }
        System.out.println("before "+call("/stats",false).body());
        var cursor=new AtomicInteger();
        long start=System.nanoTime();
        try(var pool=Executors.newFixedThreadPool(threads)) {
            for(int t=0;t<threads;t++) pool.submit(()->{
                for(int i;(i=cursor.getAndIncrement())<n;) {
                    long buyer=first+(args[0].equals("repeat")?0:i);
                    long begin=System.nanoTime();
                    int code=0;
                    try {
                        var response=call(post?"/events/1/orders?buyer="+buyer:"/events/1",post);
                        code=response.statusCode();
                        if(code==202) receipts.add(response.body());
                    } catch(Exception ignored) {
                        // Transport failures are counted as status zero.
                    }
                    times[i]=System.nanoTime()-begin;
                    codes.computeIfAbsent(code,k->new LongAdder()).increment();
                }
            });
        }
        double seconds=(System.nanoTime()-start)/1e9;
        Arrays.sort(times);
        System.out.println("after "+call("/stats",false).body());
        System.out.printf(Locale.ROOT,"mode=%s n=%d threads=%d seconds=%.3f totalRps=%.1f status=%s distinctReceipts=%d%n",
            args[0],n,threads,seconds,n/seconds,codes,receipts.size());
        for(int p:new int[]{50,95,99}) System.out.printf(Locale.ROOT,"p%d=%.2fms ",p,times[(int)Math.ceil(n*p/100.0)-1]/1e6);
        System.out.println();
    }
}
