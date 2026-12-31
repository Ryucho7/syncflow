# SyncFlow · 오프라인 판매와 메뉴 동기화

부산점이 연결을 잃은 동안 가격이 바뀌어도 판매 시점의 단가와 메뉴 버전을 보관합니다. 본사에 판매가 반영된 뒤 응답을 잃으면 같은 UUID로 대조하고, 확인된 건만 전송 대기열에서 제외합니다.

[공개 실습](https://ryucho7.github.io/flow-city/#sync) · [12단계 학습 가이드](https://ryucho7.github.io/flow-city/sync/guide.html) · [면접 문답 24개](https://ryucho7.github.io/flow-city/interview.html?project=sync) · [구현](src/main/java/flow/SyncFlow.java) · [테스트](src/test/java/flow/SyncFlowTest.java)

## 동작 방식

SQLite에 판매와 전송 대기를 한 행으로 기록합니다. 본사 PostgreSQL의 판매 트랜잭션에서 신규 건에만 재고 할당을 요청합니다. 본사는 `SyncFlow.Allocator`에 [StockFlow](https://github.com/Ryucho7/stockflow)의 `allocate`를 연결합니다. Redis는 단말 연결 신호를 보관합니다.

## 단독 빌드

JDK 21이 필요합니다. 이 저장소는 Spring 기반 Java 라이브러리입니다. Gradle Wrapper로 외부 서비스 없이 단위 테스트와 JAR 생성을 실행할 수 있습니다. 처음에는 Gradle과 의존성을 내려받습니다.

```sh
./gradlew build
```

Windows PowerShell에서는 `./gradlew.bat build`를 실행합니다. 잘못된 메뉴 버전 확인과 같은 판매 번호의 재전송을 검증합니다.

## 본사 통합

[OrderFlow 본사](https://github.com/Ryucho7/orderflow/tree/main/franchise)는 이 저장소의 검증된 커밋을 Git 서브모듈로 사용합니다. [통합 실행 방법](https://github.com/Ryucho7/orderflow/blob/main/franchise/가맹점_운영실_실행과_실험.md)에서 DB와 연동 서비스를 포함한 실습을 확인할 수 있습니다. 공개 실습은 방문자별 모의 장부를 사용합니다.

[분리 전 소스](https://github.com/Ryucho7/orderflow/tree/868c35cc26f30ec57fc9d4d3503210896d80bf76/franchise/SyncFlow)
