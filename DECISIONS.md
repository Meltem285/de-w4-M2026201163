# Qərar jurnalı

1. **Retry sayı və gecikmə:** Maksimum 5 retry; 429 və 503 üçün əvvəlcə `Retry-After`, sonra eksponensial backoff (`1, 2, 4, 8, 16 s`) və kiçik təsadüfi jitter. Serveri və şəbəkəni həddən artıq eyni anda bombardman etməkdən qorunmaq üçün seçildi. *Rədd edilən alternativ:* Sabit 2 saniyəlik retry — serverdə “thundering herd” effekti yaradır.

2. **Idempotentlik:** SQLite-də `(sensor, day)` birgə əsas açarı ilə `ON CONFLICT ... DO UPDATE`. Eyni günün təkrar işlədilməsi yeni sətir artırmır. *Rədd edilən alternativ:* sadəcə `INSERT`, çünki təkrar run-larda duplicate və ya qeyri-sabit nəticələr yaradar.

3. **Partisiyalama:** Bronze faylları `bronze/<YYYY-MM-DD>/page_<n>.json`, Silver isə `silver/<YYYY-MM-DD>.parquet` adı ilə günə görə ayrılır. Bu bir günü təkrar işləmək və audit etmək üçün faydalıdır. *Rədd edilən alternativ:* bütün ayı bir faylda saxlamaq — təkrar işləmə və bərpa daha çətin olardı.
