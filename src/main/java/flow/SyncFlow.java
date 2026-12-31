package flow;

import java.util.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.data.redis.core.StringRedisTemplate;

/** SQLite에 판매와 전송 대기를 함께 기록하는 단일 부산점 단말이다. */
@Service
public class SyncFlow {
    private final JdbcTemplate pos;
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final Allocator stock;
    private final StringRedisTemplate redis;

    /** 재기동 때 미전송 건과 단말의 연결 설정을 보존한다. */
    @org.springframework.beans.factory.annotation.Autowired
    public SyncFlow(JdbcTemplate db,TransactionTemplate tx,Allocator stock,StringRedisTemplate redis){
        this(db,tx,stock,redis,new JdbcTemplate(new DriverManagerDataSource("jdbc:sqlite:/pos/busan.db")));
    }

    /** 테스트용 단말 저장소는 실제 파일과 분리한다. */
    SyncFlow(JdbcTemplate db,TransactionTemplate tx,Allocator stock,StringRedisTemplate redis,JdbcTemplate pos){
        this.pos=pos;
        this.db=db;this.tx=tx;this.stock=stock;this.redis=redis;
        pos.execute("create table if not exists menu(sku integer primary key,price int,active int,rev int)");
        pos.execute("create table if not exists queue(id text primary key,sku int,price int,rev int,sent int default 0)");
        pos.execute("create table if not exists link(id text primary key,mode text)");
        pos.update("insert or ignore into link values('init','online')");
    }

    private String mode(){return pos.queryForObject("select mode from link order by rowid desc limit 1",String.class);}

    /** 중복 요청을 기존 결과로 처리한다. 같은 키로 다른 품목을 팔 수 없다. */
    public synchronized void local(String action,UUID id){
        String key=id.toString();
        var old=pos.queryForList("select mode from link where id=?",key);
        var sold=pos.queryForList("select sku from queue where id=?",key);
        boolean sale=action.equals("sell")||action.equals("latte");
        int sku=action.equals("sell")?1:2;
        if(!old.isEmpty()||!sold.isEmpty()){
            if(sale&&!sold.isEmpty()&&(int)sold.getFirst().get("sku")==sku)return;
            if(!old.isEmpty()&&action.equals(old.getFirst().get("mode")))return;
            throw new IllegalStateException("같은 요청 번호의 내용이 다릅니다.");
        }
        if(sale){
            if(pos.update("insert into queue(id,sku,price,rev) select ?,sku,price,rev from menu where sku=? and active=1",key,sku)!=1)
                throw new IllegalStateException("판매 중지 또는 메뉴 수신 전입니다.");
        }else pos.update("insert into link values(?,?)",key,action);
    }

    /** 중앙 커밋 뒤에만 단말을 갱신한다. ACK 유실 모드에서는 동일 판매를 계속 대조한다. */
    @Scheduled(fixedDelay=1200)
    public synchronized void reconcile(){
        String mode=mode();
        if(mode.equals("offline"))return;
        for(var sale:pos.queryForList("select * from queue where sent=0 order by rowid limit 100")){
            UUID id=UUID.fromString((String)sale.get("id"));
            tx.executeWithoutResult(s->{
                int sku=(int)sale.get("sku");
                var now=db.queryForMap("select price,active from catalog where id=? for share",sku);
                boolean stopped=!(boolean)now.get("active");
                String verdict=stopped?"중지 품목 검토":now.get("price").equals(sale.get("price"))?"반영":"이전 가격 반영";
                if(db.update("insert into sales(id,sku,price,rev,verdict) values(?,?,?,?,?) on conflict do nothing",
                    id,sku,sale.get("price"),sale.get("rev"),verdict)==1){
                    if(!stopped&&!stock.allocate(id,sku==2,"POS"))
                        db.update("update sales set verdict='재고 검토' where id=?",id);
                }else if(db.queryForObject("select count(*) from sales where id=? and sku=? and price=? and rev=?",Integer.class,
                    id,sku,sale.get("price"),sale.get("rev"))!=1) throw new IllegalStateException("판매 번호 충돌");
            });
            if(mode.equals("lost"))return;
            pos.update("update queue set sent=1 where id=?",id.toString());
        }
        // 늦게 도착한 구버전 메뉴로 되돌아가지 않는다.
        for(var item:db.queryForList("select * from catalog where id<=2"))
            pos.update("insert into menu values(?,?,?,?) on conflict(sku) do update set price=excluded.price,active=excluded.active,rev=excluded.rev where menu.rev<excluded.rev",
                item.get("id"),item.get("price"),(boolean)item.get("active")?1:0,item.get("rev"));
        recordHeartbeat();
    }

    /** 로컬에서는 공유 캐시에 기록하고 공개 체험은 요청별 장부에만 표시한다. */
    protected void recordHeartbeat(){
        redis.opsForValue().set("busan:heartbeat","1",java.time.Duration.ofSeconds(5));
    }

    /** 변경 이력과 판매 가격을 그대로 노출해 보류와 반영을 구분한다. */
    public synchronized Map<String,Object> state(){
        return Map.of("mode",mode(),"pos",pos.queryForList("select * from menu order by sku"),
            "pending",pending(),"hq",db.queryForList("select * from catalog where id<=2 order by id"),
            "totals",db.queryForMap("select count(*) as received,coalesce(sum(price) filter(where verdict like '%반영'),0) as gross,count(*) filter(where verdict like '%검토') as review from sales"),
            "sales",db.queryForList("select * from sales order by at desc limit 8"),
            "fleet",db.queryForObject("select count(*) from fleet where version=(select sum(rev) from catalog where id<=2)",Integer.class));
    }

    /** 가상 단말은 실제 메뉴를 내려받은 후 해당 버전만 확인할 수 있다. */
    public Map<String,Object> pull(int store){
        if(store<1||store>10000)throw new IllegalArgumentException();
        var rows=db.queryForList("select id,name,price,active,rev from catalog where id<=2 order by id");
        long version=rows.stream().mapToLong(r->((Number)r.get("rev")).longValue()).sum();
        return Map.of("store",store,"version",version,"menu",rows);
    }

    /** 구버전이나 미래 버전의 ACK로 최신 반영 건수를 늘리지 않는다. */
    public void acknowledge(int store,long version){
        if(store<1||store>10000||version<2)throw new IllegalArgumentException();
        if(db.update("update fleet set version=? where store=? and version<=? and ?=(select sum(rev) from catalog where id<=2)",
            version,store,version,version)!=1)throw new IllegalStateException("메뉴를 다시 받으세요.");
    }

    /** 관측 지표도 단말 전송 대기열에서 직접 읽는다. */
    public synchronized int pending(){return pos.queryForObject("select count(*) from queue where sent=0",Integer.class);}

    /** 본사 판매 트랜잭션에서만 재고를 배정한다. 구현체는 통합 애플리케이션이 연결한다. */
    @FunctionalInterface
    public interface Allocator {
        /** 같은 판매 번호의 중복 여부는 호출 전 판매 원장에서 확인한다. */
        boolean allocate(UUID id,boolean latte,String channel);
    }
}
