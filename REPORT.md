# Hesabat

## API kəşfi

- ID: `M2026201163`
- Mock API üçün istifadə olunan rəqəmli hissə: `2026201163`
- City: **Şəki**
- Sensor sayı: **6** (`S76-1` ... `S76-6`)
- Bir gün (per_page=20): ümumilikdə 144 sorğu nəticəsi, 8 səhifə (7 x 20 + 1 x 4)
- İlkin kəşf sorğusu: `200 OK`

## İlk 7 günlük run

- Cəmi sorğu: **72**
- 429: **3**
- 503: **13**
- Təkrar cəhd: **16**
- Ən uzun gözləmə: logdakı ən böyük retry gecikməsi **2.47 s**

## Təkrar idempotent run

- 2026-11-03 əvvəl: **42**
- 2026-11-03 sonra: **42**
- Nəticə: COUNT(*) dəyişməyib; `(sensor, day)` upsert işləyir.

## Gold nəticəsi

PM2.5 > 35 həddini ən çox aşan sensor/gün: **S76-1 / 2026-11-06**, **10 saat**.

Qısa təcrübə: `Jitter`, eyni anda bir neçə retry olarkən sorğuların hamısının eyni anda təkrar vurmasını azaldır; loglar isə real 429/503 cavabları və Retry-After davranışını izah etmək üçün sübutdur.
