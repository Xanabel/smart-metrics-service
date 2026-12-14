# Smart Metrics Service

Учебный итоговый проект: потоковая обработка метрик, прогнозирование нагрузки и обнаружение аномалий на Go с Redis, Kubernetes и мониторингом Prometheus/Grafana.

**Финальная версия:** 1.2.0. **Среда испытаний:** локальный Docker Desktop / Kind, один узел Kubernetes, 4 CPU, 16 ГБ оперативной памяти компьютера (около 7,7 ГиБ выделено Docker). Финальный нагрузочный эксперимент проведён 14.12.2026.

## 1. Цель и результаты

Сервис принимает JSON-метрики CPU и RPS, анализирует скользящее окно из 50 наблюдений, прогнозирует следующее значение и выявляет аномалии. Kafka и внешние библиотеки машинного обучения не используются.

| Критерий | Полученный результат |
|---|---|
| Нагрузка около 1000 RPS | 996,33 RPS за весь финальный тест; около 1000 RPS в устойчивой фазе |
| Средняя задержка менее 50 мс | 20,04 мс (Locust); P95 = 82 мс, P99 = 170 мс |
| Успешность запросов не менее 99% | 99,9926% за финальное испытание, не долгосрочный SLA |
| Точность прогноза более 70% | 96,58% (100 − MAPE) на синтетическом ряду CPU |
| Доля ложных срабатываний менее 10% | 0% на отдельном синтетическом тесте |
| Размер образа менее 300 МБ | 28,29 МБ (Docker; отображаемый content size около 8,01 МБ) |
| Масштабирование | 2 → 4 → 5 → 2 реплики |
| Эффект кэширования | Серверная задержка ниже на 31,48%; клиентская задержка не улучшилась |
| Мониторинг | 3 дашборда Grafana, проверенная доставка алерта в Alertmanager |

## 2. Архитектура

```mermaid
flowchart LR
    C[Клиент / Locust] --> N[NGINX Ingress]
    N --> S[Service ClusterIP]
    S --> A[Go replica 1]
    S --> B[Go replica 2 ... 5]
    A <--> R[(Redis / PVC)]
    B <--> R
    A --> P[Prometheus]
    B --> P
    P --> G[Grafana]
    P --> M[Alertmanager]
    K[Metrics Server] --> H[HPA CPU 70%]
    H --> D[Deployment]
    D -.-> A
    D -.-> B
```

HTTP-обработчик проверяет входные данные и отправляет задачу в буферизированный канал. Рабочая goroutine выполняет аналитику; Redis хранит общую историю для всех реплик. Lua-скрипт атомарно получает предыдущие наблюдения, увеличивает sequence, добавляет новую метрику и ограничивает размер списка. Второй Lua-скрипт защищает публикацию последнего результата и снимка от устаревших записей по sequence. Redis обеспечивает согласованную общую историю; это не гарантия доставки exactly-once при сетевых сбоях.

### Алгоритмы

- Rolling Average: среднее арифметическое последних N наблюдений (N = 50). Оно используется и как прогноз следующего значения.
- Z-score: z = (x − μ) / σ, где σ — стандартное отклонение генеральной совокупности предыдущих наблюдений. Аномалия определяется при |z| > 2. Если σ = 0, отклонение от постоянного среднего считается аномалией, числовой z-score возвращается равным нулю.
- Аномалии вычисляются по предыдущему окну, до включения текущего значения. `window_ready` показывает завершение прогрева; метрики качества аномалий учитывают прогретое окно.
- Результат анализа кэшируется на 300 секунд. Снимок входных данных сохраняется отдельно для повторного расчёта без изменения истории.

### Redis

| Ключ | Назначение |
|---|---|
| `smart-metrics:history` | Последние 50 наблюдений |
| `smart-metrics:sequence` | Общий порядковый номер |
| `smart-metrics:analysis:latest` | Последний результат, TTL 300 с |
| `smart-metrics:analysis:sequence` | Защита от устаревших записей |
| `smart-metrics:analysis:snapshot` | Снимок для повторного расчёта |

Политика вытеснения `volatile-lru`, лимит памяти Redis 128 МБ. Постоянные ключи истории и sequence не имеют TTL. В Kubernetes включён AOF и PVC 1 GiB. Redis работает в standalone-режиме: он остаётся единой точкой отказа.

## 3. Технологии и версии

| Компонент | Версия испытаний |
|---|---|
| Go / builder | 1.24.13 |
| Runtime | Alpine 3.22 |
| go-redis | 9.7.0 |
| Prometheus Go client | 1.21.1 |
| Docker Desktop / Engine | 4.102.0 / 29.10.1 (финальный запуск) |
| Kubernetes / kubectl | 1.36.4 / 1.36.1 |
| Helm | 4.3.3, в контейнере `alpine/helm:4.3` |
| Redis Compose | 7.4.2-alpine |
| Redis Helm chart / сервер | Bitnami 28.3.17 / 8.10.5 (digest в values) |
| NGINX Ingress Controller chart / app | 2.9.0 / 5.8.0 |
| Metrics Server chart / app | 3.14.0 / 0.9.0 |
| Prometheus chart / app | 31.0.2 / 3.16.0 |
| Grafana chart / app | 15.0.0 / 13.4.0-distroless |
| Locust | 2.47.0 |

Теги базовых образов и Helm-контейнера не являются неизменяемыми digest; для побитовой воспроизводимости следует фиксировать и их. Версии chart и Go-зависимостей зафиксированы, `go.sum` хранится в репозитории.

## 4. Структура репозитория

```text
analytics/       Rolling Average, Z-score, engine, recompute и тесты
cache/           Redis, Lua-скрипты, история, snapshots и тесты
handlers/        HTTP API
models/          Метрики и результаты анализа
monitoring/      Инструментирование Prometheus
k8s/             Deployment, Service, Ingress, HPA, Helm values, Locust Jobs
dashboards/      Три JSON-дашборда Grafana
load-tests/      Сценарии Locust, CSV, HTML, логи, pprof
docs/            Материалы для защиты проекта
Dockerfile       Многоэтапная сборка
docker-compose.yml  Локальный запуск
go.mod, go.sum      Зависимости
main.go             Точка входа
```

По подсчёту PowerShell (без резервных копий): 18 Go-файлов, 1989 строк, из них 1263 строки основного кода и 726 строк тестов. Подсчёт относится к строкам, учитываемым `Measure-Object -Line`.

## 5. HTTP API

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/ingest` | Приём и анализ метрики |
| GET | `/analyze` | Последний кэшированный результат |
| GET | `/analyze?cache=on` | Явное чтение кэша, `X-Cache: HIT` |
| GET | `/analyze?cache=off` | Повторный расчёт по снимку, `X-Cache: BYPASS` |
| GET | `/health` | Liveness |
| GET | `/ready` | Readiness, проверка Redis (доступен через Service/Pod) |
| GET | `/metrics` | Метрики Prometheus |

Пример для PowerShell после запуска (порт 8082 для Compose, 8080 для Ingress):

```powershell
$base = 'http://localhost:8082'
$body = @{
    timestamp = [DateTime]::UtcNow.ToString('o')
    cpu = 50.25
    rps = 1001.5
} | ConvertTo-Json -Compress
Invoke-RestMethod -Method Post -Uri "$base/ingest" -ContentType 'application/json' -Body $body
Invoke-RestMethod -Uri "$base/analyze"
Invoke-RestMethod -Uri "$base/analyze?cache=off"
```

Ответ включает sequence, timestamp, cpu, rps, average_cpu, average_rps, predicted_cpu, predicted_rps, z-score, признаки аномалии, window_size и window_ready. CPU должен лежать в диапазоне 0–100, RPS неотрицателен, timestamp обязателен. Некорректный JSON или параметры возвращают 400, отсутствие результата — 404, недоступность Redis/аналитики — 503. Кэшированный результат может истечь при отсутствии новых POST.

## 6. Локальный запуск Docker Compose

Все команды приведены для PowerShell из корня проекта. Установка Go, Helm и Locust на Windows не требуется. Нужен работающий Docker Desktop.

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose ps
curl.exe --noproxy "*" http://localhost:8082/health
curl.exe --noproxy "*" http://localhost:8082/ready
```

Приложение доступно только через loopback 127.0.0.1:8082. Redis не публикуется на хосте. pprof отключён. Для остановки `docker compose down` (без `-v`, чтобы сохранить данные). При повторном запуске на старом томе учитывайте совместимость форматов истории.

Финальная Compose-конфигурация проверена через `docker compose config`; функциональность образа 1.2.0 проверялась также в отдельных Docker-контейнерах и Kubernetes. Полный повторный нагрузочный тест изменённой Compose-конфигурации не проводился.

## 7. Развёртывание Kubernetes

Инструкция предназначена для нового локального кластера Docker Desktop / Kind. Для существующего экспериментального кластера не нужно повторно выполнять установку или удалять PVC. Перед применением проверяйте контекст.

### 7.1. Подготовка

Включить Kubernetes в Docker Desktop (Kind, один узел).

```powershell
kubectl config current-context
kubectl get nodes
kubectl create namespace smart-metrics --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
```

Для Helm в Docker используем API текущего локального кластера. Следующая функция рассчитана на конфигурацию Docker Desktop с сертификатами в kubeconfig и API на 127.0.0.1:

```powershell
$api = kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}'
$apiPort = ([uri]$api).Port
function Invoke-ProjectHelm {
    docker run --rm `
        -v "${HOME}/.kube/config:/root/.kube/config:ro" `
        -v "${PWD}/k8s:/charts:ro" `
        alpine/helm:4.3 @args `
        --kube-apiserver "https://host.docker.internal:$apiPort" `
        --kube-tls-server-name 127.0.0.1
}
Invoke-ProjectHelm version
```

Если используется другой тип kubeconfig (например, ссылки на внешние файлы сертификатов), потребуется адаптировать монтирование. TLS-проверку API не отключаем.

### 7.2. Redis, NGINX и Metrics Server

```powershell
Invoke-ProjectHelm upgrade --install redis oci://registry-1.docker.io/bitnamicharts/redis --version 28.3.17 -n smart-metrics -f /charts/redis-values.yaml --wait
Invoke-ProjectHelm upgrade --install nginx-ingress oci://ghcr.io/nginx/charts/nginx-ingress --version 2.9.0 -n nginx-ingress --create-namespace -f /charts/nginx-values.yaml --wait
Invoke-ProjectHelm upgrade --install metrics-server metrics-server --repo https://kubernetes-sigs.github.io/metrics-server/ --version 3.14.0 -n kube-system -f /charts/metrics-server-values.yaml --wait
kubectl exec -n smart-metrics redis-master-0 -- redis-cli ping
kubectl top nodes
```

Metrics Server использует `--kubelet-insecure-tls` только для локального учебного кластера. Redis без аутентификации — также локальное учебное упрощение.

### 7.3. Импорт образа и приложение

```powershell
docker build -t smart-metrics-service:1.2.0 .
docker save --platform linux/amd64 -o smart-metrics-service-1.2.0.tar smart-metrics-service:1.2.0
cmd.exe /c "docker exec --privileged -i desktop-control-plane ctr -n k8s.io images import --platform linux/amd64 - < smart-metrics-service-1.2.0.tar"
docker exec desktop-control-plane crictl images | Select-String 'smart-metrics'
kubectl apply -f .\k8s\configmap.yaml -f .\k8s\deployment.yaml -f .\k8s\service.yaml -f .\k8s\ingress.yaml -f .\k8s\hpa.yaml
kubectl rollout status deployment/smart-metrics -n smart-metrics
kubectl get pods,svc,hpa,ingress -n smart-metrics
```

Имя `desktop-control-plane` и архитектура amd64 соответствуют испытанной среде. На другом Kind-кластере импорт адаптируется под его узлы. Deployment использует `imagePullPolicy: Never`. Для облачного кластера необходимо использовать доступный узлам registry и соответствующую политику загрузки образа.

Настройки приложения: 2 реплики, CPU request 100m / limit 500m, memory request 64Mi / limit 256Mi. HPA: min 2, max 5, CPU 70% от request. ConfigMap: окно 50, порог 2, TTL 300, pprof false.

В отдельном терминале:

```powershell
kubectl port-forward -n nginx-ingress svc/nginx-ingress-controller 8080:80
```

Проверка из основного терминала: `curl.exe --noproxy "*" http://localhost:8080/health`. Для `/ready` можно использовать отдельный port-forward Service приложения `kubectl port-forward -n smart-metrics svc/smart-metrics 8082:8080`.

## 8. Мониторинг

```powershell
Invoke-ProjectHelm upgrade --install prometheus prometheus --repo https://prometheus-community.github.io/helm-charts --version 31.0.2 -n monitoring -f /charts/prometheus-values.yaml -f /charts/prometheus-alerts.yaml --wait
Invoke-ProjectHelm upgrade --install grafana grafana --repo https://grafana-community.github.io/helm-charts --version 15.0.0 -n monitoring -f /charts/grafana-values.yaml --wait
kubectl get pods,pvc -n monitoring
```

В отдельных терминалах:

```powershell
kubectl port-forward -n monitoring svc/prometheus-server 9090:80
# Другой терминал:
kubectl port-forward -n monitoring svc/grafana 3000:80
# Другой терминал:
kubectl port-forward -n monitoring svc/prometheus-alertmanager 9093:9093
```

Интерфейсы: http://localhost:9090, http://localhost:3000, http://localhost:9093. При первоначальной установке пароль Grafana берётся из созданного Helm Secret локально; не публикуйте его, kubeconfig или сгенерированные манифесты с Secret. После смены пароля через Grafana CLI сохранённый Helm Secret может содержать прежнее значение: для дальнейшего управления секретами требуется отдельная синхронизация. Пароль действующего экземпляра был изменён, вход проверен.

Datasource Prometheus provisioned через `grafana-values.yaml` (uid `prometheus`). Импортировать JSON из `dashboards/`:

1. `traffic-availability.json` — RPS, успешность, доступные реплики.
2. `latency-cache.json` — mean/P95/P99, операции и hit ratio кэша.
3. `anomaly-forecasting.json` — частота аномалий, прогноз CPU/RPS, размер окна.

PromQL (проверка доступности двух реплик):

```promql
sum(up{namespace="smart-metrics",app="smart-metrics"})
```

Суммарный RPS:

```promql
sum(rate(http_requests_total{namespace="smart-metrics",app="smart-metrics"}[1m]))
```

Средняя серверная задержка, мс:

```promql
1000 * sum(rate(http_request_duration_seconds_sum{namespace="smart-metrics",app="smart-metrics"}[1m]))
/ sum(rate(http_request_duration_seconds_count{namespace="smart-metrics",app="smart-metrics"}[1m]))
```

Алерт `HighAnomalyRate`: `sum(increase(anomalous_events_total{namespace="smart-metrics",app="smart-metrics"}[1m])) > 5`. В ходе проверки зафиксированы FIRING в Prometheus и получение алерта Alertmanager. Внешние уведомления (email/мессенджеры) не настроены. `increase()` экстраполирует значения на окно, поэтому число на графике может быть дробным.

## 9. Автоматические тесты

```powershell
docker run --rm -v "${PWD}:/app" -v smart-metrics-go-cache:/go/pkg/mod -w /app golang:1.24.13 go test -v ./...
docker run --rm -v "${PWD}:/app" -v smart-metrics-go-cache:/go/pkg/mod -w /app golang:1.24.13 go vet ./...
```

Для полного запуска Redis integration tests (временная отдельная сеть и Redis, не рабочий кластер):

```powershell
docker network create smart-metrics-test
docker run -d --name smart-metrics-redis-test --network smart-metrics-test redis:7.4.2-alpine
docker exec smart-metrics-redis-test redis-cli ping
docker run --rm --network smart-metrics-test -e REDIS_TEST_ADDR=smart-metrics-redis-test:6379 -v "${PWD}:/app" -v smart-metrics-go-cache:/go/pkg/mod -w /app golang:1.24.13 go test -race -v ./...
docker rm -f smart-metrics-redis-test
docker network rm smart-metrics-test
```

Без `REDIS_TEST_ADDR` интеграционные тесты пропускаются. Для версии 1.2.0 зафиксированы 17 верхнеуровневых тестов и 4 подтеста, успешный `-race` и `go vet`. Логи: `load-tests/cache-benchmark-tests.log`, `load-tests/optimization-tests.log`.

Синтетические данные: 1000 наблюдений для оценки прогноза CPU (950 прогнозов после прогрева; MAPE 3,42%, точность 96,58%). Отдельный тест обнаружения аномалий: 50 TP, 950 TN, 0 FP, 0 FN; FPR = FP/(FP+TN) = 0%, recall = 100%. Результаты относятся к выбранным генераторам и не доказывают такую же точность на реальных производственных метриках.

## 10. Нагрузочные испытания Locust

Тесты выполнялись внутри Kubernetes через NGINX Service (не через port-forward). Сценарий `load-tests/locustfile.py`: FastHttpUser, 80% POST /ingest и 20% GET /analyze, приблизительно 5% искусственных аномалий в POST, 5 запросов в секунду на пользователя, случайные значения метрик. При 100 и 200 пользователях целевые скорости — 500 и 1000 RPS.

Перед новым испытанием убедиться в готовности Redis и приложения, отправить свежую метрику, чтобы GET не получил 404 из-за истёкшего TTL. Для тестов качества после прогрева заполнить окно 50 наблюдениями.

```powershell
kubectl create configmap locust-script -n smart-metrics --from-file=locustfile.py=.\load-tests\locustfile.py --dry-run=client -o yaml | kubectl apply -f -
# Выбрать один Job; не запускать несколько одновременно:
kubectl apply -f .\k8s\locust-final-1000-job.yaml
kubectl logs -n smart-metrics -f job/locust-final-1000
```

В отдельном терминале `kubectl get hpa -n smart-metrics -w`. При повторном запуске Job с тем же именем потребуется удалить старый Job после сохранения отчётов; новые результаты с тем же префиксом могут перезаписать файлы на PVC. Для защиты истории используйте отдельное имя и префикс. Исходные экспериментальные YAML не изменяйте ради подгонки результатов.

Варианты Job: `locust-smoke-job.yaml` (50 RPS, 30 с), `locust-100-job.yaml` (100 RPS, 60 с), `locust-500-job.yaml` (500 RPS, 5 мин), `locust-1000-job.yaml` (1000 RPS, 5 мин), `locust-final-1000-job.yaml` (финальный тест, 1000 RPS, 5 мин). Первые тесты проводились на версии 1.0.0; запуск этих же манифестов на 1.2.0 не воспроизводит исходную версию приложения.

Сохранение HTML/CSV с PVC (после завершения Job):

```powershell
kubectl apply -f .\k8s\locust-results-reader.yaml
kubectl wait --for=condition=Ready pod/locust-results-reader -n smart-metrics --timeout=120s
kubectl exec -n smart-metrics locust-results-reader -- ls /results
New-Item -ItemType Directory -Force .\load-tests\results-new
$files = kubectl exec -n smart-metrics locust-results-reader -- ls /results | Where-Object { $_ -like 'locust-final-1000*' }
foreach ($file in $files) {
    kubectl cp "smart-metrics/locust-results-reader:/results/$file" ".\load-tests\results-new\$file"
}
kubectl delete pod locust-results-reader -n smart-metrics
```

### Результаты основных испытаний

| Версия | Цель RPS | Запросы | Ошибки | Факт RPS | Mean, мс | P95, мс | P99, мс |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1.0.0 | 50 | 1472 | 0 | 49,83 | ≈7 | 24 | 65 |
| 1.0.0 | 100 | 5980 | 0 | 100,25 | ≈5 | 13 | 53 |
| 1.0.0 | 500 | 148850 | 5 | 496,76 | 12,09 | 42 | 120 |
| 1.0.0 | 1000 | 296843 | 33 | 992,13 | 24,19 | 100 | 220 |
| 1.2.0 | 1000 | 297859 | 22 | 996,33 | 20,04 | 82 | 170 |

Источники: итоговые логи и HTML Locust; периодические CSV отдельных запусков содержат немного меньше запросов. Финальный CSV совпадает с итоговым количеством. Ошибки финального теста: 22 POST с HTTP 0, с 17:05:17 по 17:05:37 UTC 14.12.2026, без ошибок GET. HTTP 0 означает отсутствие полученного HTTP-ответа, а не код ответа сервера. Интервал совпадает с ранней фазой нагрузки; связь с HPA возможна, но не доказана. Job имеет статус Failed из-за ненулевого exit code Locust, хотя тест завершился и отчёты сохранены.

При переходе от 1.0.0 к 1.2.0: mean снизилась примерно на 17,14%, P95 на 18%, P99 на 22,73%, количество ошибок с 33 до 22. Изменились и подготовка теста, и реализация приложения; вклад каждого изменения отдельно не измерен. Средняя задержка удовлетворяет требованию <50 мс, P95 и P99 при 1000 RPS — нет. Успешность запросов не эквивалентна долгосрочной доступности.

## 11. Профилирование и оптимизация

Версия 1.0.0 хранила историю метрик в JSON. pprof выявил значительные аллокации в `AppendHistory` и `json.Unmarshal`. Версия 1.1.0 использует компактный формат CPU,RPS для истории, с поддержкой чтения старого JSON. Timestamp текущего события сохраняется в результате и снимке; для вычислений над историей используются CPU/RPS.

Проверена миграция 50 старых записей в новый формат. Для обновления был временно остановлен Deployment и отключён HPA, затем восстановлены после обновления образа. Старый код не читает новый формат, поэтому простой откат образа без согласованного восстановления данных небезопасен.

| Показатель | До | После (1.1.0) |
|---|---:|---:|
| Размер текстовой истории, 50 записей | 3412 байт | 321 байт |
| pprof alloc_space (снимок) | 175,92 МБ | 81,85 МБ |
| AppendHistory, cumulative alloc_space | 118,03 МБ | 19,51 МБ |
| CPU samples / длительность профиля | 1,04 с / 8 с | 0,69 с / 8,05 с |
| Locust 500 RPS, 2 мин — P95 | 48 мс | 34 мс |
| P99 | 120 мс | 89 мс |
| Ошибки | 13 | 34 |

Текстовая история уменьшилась на 90,59% (разные значения наблюдений, без внутренних накладных расходов Redis). Профили `alloc_space` накопительные, зависят от времени жизни и нагрузки отдельной реплики; сравнение описательное, не нормировано на запрос. P95/P99 улучшились, но число ошибок выросло. Профили и текстовые расшифровки: `load-tests/profiles/`; отчёты: `results-profile-before/`, `results-profile-after/`.

Для нового профилирования потребуется временно включить ENABLE_PPROF, перезапустить Deployment, выполнить port-forward к конкретному Pod и получить `/debug/pprof/profile?seconds=8`, `/debug/pprof/heap`, `/debug/pprof/allocs`, `/debug/pprof/goroutine`. Анализ выполняется `go tool pprof -top` в Go-контейнере. После исследования pprof снова отключается. В финальном развёртывании он отключён.

## 12. Эксперимент HIT / BYPASS (1.2.0)

Добавлен снимок анализа, позволяющий повторно вычислить точно тот же результат без изменения истории. Тесты подтверждают равенство JSON, sequence и защиту от устаревшей публикации. Для сравнения использовались две фиксированные реплики, без HPA, 100 пользователей, около 500 RPS, 2 минуты на каждый режим, только GET. Locust проверял HTTP 200, X-Cache, sequence и готовое окно. Снимок один и тот же для обоих режимов.

Воспроизведение: заполнить окно, временно отключить HPA и зафиксировать 2 реплики, создать ConfigMap `locust-cache-script` из `load-tests/locust_cache_benchmark.py`. В копиях `locust-cache-hit-job.yaml` и `locust-cache-bypass-job.yaml` подставить фактический `EXPECTED_SEQUENCE` свежей метрики (число в исходном YAML относится к историческому эксперименту). Запустить HIT до истечения TTL, затем BYPASS, не отправляя POST между режимами. После эксперимента восстановить HPA из `k8s/hpa.yaml`. Не выполнять эти действия на работающем кластере без необходимости.

| Показатель | HIT | BYPASS |
|---|---:|---:|
| Запросы (итоговый лог) | 59876 | 59899 |
| Ошибки | 0 | 0 |
| RPS (итоговый лог) | 500,25 | 500,63 |
| Mean клиента (CSV), мс | 24,590012 | 21,362335 |
| Mean сервера (Prometheus), мс | 1,365476 | 1,992825 |
| P95 клиента, мс | 45 | 42 |

Снижение серверной задержки: `(1 − 1,365476 / 1,992825) × 100% = 31,48%`. Клиентская средняя задержка HIT, напротив, выше на 15,11% относительно BYPASS. Целевое улучшение на 20% подтверждено только серверным измерением. Измерения последовательные, по одному запуску на режим; влияние сети, очередей и фоновой нагрузки не исключено. CSV HIT/BYPASS — периодические снимки (59700 и 59699 запросов соответственно), а не итоговые счётчики.

PromQL для серверного среднего (подставить endpoint `/analyze_uncached` для BYPASS):

```promql
1000 * sum(increase(http_request_duration_seconds_sum{namespace="smart-metrics",app="smart-metrics",method="GET",endpoint="/analyze"}[3m]))
/ sum(increase(http_request_duration_seconds_count{namespace="smart-metrics",app="smart-metrics",method="GET",endpoint="/analyze"}[3m]))
```

Источники: `load-tests/prometheus-cache-hit.json`, `prometheus-cache-bypass.json`, `results-cache-hit/`, `results-cache-bypass/`, `cache-efficiency-summary.csv` (сводка первоначальных округлённых клиентских значений). Для точного сравнения в этой таблице использованы CSV Locust.

## 13. Ограничения и дальнейшее развитие

- Локальный одноузловой кластер, один Redis, нет подтверждённой устойчивости к отказу узла. Для production — Redis HA, резервное копирование, TLS, аутентификация, NetworkPolicy и управление секретами.
- HPA упирался в максимум 5 реплик при 1000 RPS. Необходимо подобрать resource requests/limits и параметры масштабирования по повторным экспериментам.
- Средняя задержка скрывает хвост распределения; нужны отдельные SLO для P95/P99, анализ HTTP 0, readiness и сетевых соединений.
- Для оценки кэширования нужны повторные чередующиеся HIT/BYPASS эксперименты, одинаковый прогрев и независимые измерения сети.
- Rolling Average и Z-score чувствительны к смене режима и загрязнению окна аномалиями. Следующий этап — EWMA, устойчивые оценки, сезонность и реальные размеченные данные.
- Не все образы зафиксированы digest; для CI/CD целесообразны сборка, автоматические тесты и сканирование зависимостей/образов.

## 14. Материалы экспериментов

Основные доказательства: `load-tests/locust-final-1000.log`, `load-tests/hpa-final-1000.log`, `load-tests/results-final-1000/locust-final-1000.html`, CSV результатов, логи автоматических тестов, pprof и JSON дашбордов. Скриншоты, отчёт и презентация размещаются в `docs/` при подготовке к сдаче. Сгенерированные Helm-манифесты и локальные резервные копии исключены через `.gitignore`.

Проект создан в учебных целях. Приведённые экспериментальные показатели относятся к указанной локальной среде и не являются гарантией производительности в других условиях.
