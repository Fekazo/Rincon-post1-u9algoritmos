# Prolifing — Profiling y Paralelismo Medido

Pipeline de procesamiento de registros con 4 estrategias de ejecución, medido con JMH.

## Implementaciones

| Método | Estrategia |
|---|---|
| `sequential()` | Stream secuencial |
| `parallelStream()` | `parallelStream()` sobre ForkJoinPool.commonPool() |
| `processAsync()` | `CompletableFuture` con pool I/O dedicado (núcleos × 4) |
| `forkJoin()` | `RecursiveTask` divide-y-vencerás con umbral 50 |

## Hipótesis previa a los benchmarks

1. **sequential** → el más lento. `enrich` (sleep 0.5 ms) domina la latencia total.
2. **parallelStream** → mejora parcial (~2-4×). `transform` se beneficia, pero `enrich` bloquea los hilos del commonPool.
3. **processAsync** → el más rápido (~4-8×). Pool I/O grande absorbe la latencia de `enrich` sin saturar los hilos CPU.
4. **forkJoin** → similar a `parallelStream`. El umbral 50 no mitiga el bloqueo I/O en las tareas hoja.

---

## Resultados JMH

mvn package && java -jar target/benchmarks.jar


### Throughput (ops/ms) — mayor es mejor

| Implementación | N=100 | N=1000 | N=5000 |
|---|---|---|---|
| sequential | 0.010 | 0.001 | ~0.0002 |
| parallelStream | 0.140 | 0.015 | 0.003 |
| forkJoin | 0.019 | 0.010 | 0.003 |
| processAsync | *no ejecutado* | | |

### Latencia promedio (ms/op) — menor es mejor

| Implementación | N=100 | N=1000 | N=5000 |
|---|---|---|---|
| sequential | 101.8 | 1019.1 | 5177.6 |
| parallelStream | 7.2 | 65.8 | 325.0 |
| forkJoin | 52.0 | 97.5 | 370.6 |
| processAsync | *no ejecutado* | | |

---

## Análisis

### Speedup empírico (latencia sequential / latencia paralela)

| N | parallelStream | forkJoin |
|---|---|---|
| 100 | 14.1× | 2.0× |
| 1000 | 15.5× | 10.5× |
| 5000 | 15.9× | 14.0× |

### ¿Por qué parallelStream supera la hipótesis inicial (2-4×)?

La hipótesis asumió que `enrich` bloquearía el commonPool. En realidad, `parallelStream` paraleliza todo el pipeline: cada hilo ejecuta el ciclo completo sobre su subconjunto de registros, y el sleep de 0.5 ms se solapa entre hilos. 2500 ms de sleep / 16 hilos ≈ 156 ms por hilo, más CPU.

### forkJoin vs parallelStream

- **N=100**: forkJoin es 7× más lento. Con umbral 50 solo se crean 2 tareas; `left.join()` serializa y añade overhead.
- **N≥1000**: forkJoin se acerca a parallelStream, pero `join()` bloquea el hilo invocador, con menor eficiencia que el work-stealing del commonPool.

### Cuello de botella remanente

`enrich` (sleep 0.5 ms). Ningún grado de paralelismo CPU elimina latencia artificial fija. Se mitiga con pool grande (processAsync) o lookup asíncrono real.

---

## Conclusiones

### Speedup empírico vs Ley de Amdahl

La carga de trabajo es *embarrassingly parallel* (fracción paralelizable f ≈ 1.0). La ley de Amdahl predice speedup máximo = número de hilos disponibles. Con ~16 núcleos:

- **parallelStream** alcanza speedup 14-16×, rozando el límite teórico. La pequeña brecha (<0.5×) se atribuye a overhead de división del Spliterator y coordinación del commonPool.
- **forkJoin** converge a ~14× para N≥5000, igualando el límite teórico una vez que el overhead de creación de tareas se diluye con lotes grandes.
- **Speedup teórico ≈ speedup empírico** para N grande: la paralelización del pipeline completo sobre el commonPool es óptima para este workload CPU+I/O mixto.

### Lecciones aprendidas

1. **parallelStream es suficiente para embarrassingly parallel**: cuando no hay dependencias entre elementos y el trabajo por elemento es balanceado, el Spliterator automático logra speedup casi lineal sin código adicional.
2. **ForkJoinTask añade overhead innecesario**: para streams ya balanceados, el divide-y-vencerás manual no aporta beneficio sobre parallelStream y perjudica en lotes pequeños.
3. **El cuello de botella I/O no se elimina con más CPU**: la latencia de sleep es fija. La estrategia correcta para I/O-bound puro es aumentar el tamaño del pool (processAsync) o usar I/O no bloqueante.
4. **JMH + test de regresión forman un ciclo de optimización seguro**: el benchmark mide el throughput real, y el test de regresión actúa como canario en CI para detectar degradaciones.

### Recomendación de implementación en producción

Para pipelines mixtos CPU+I/O como este: usar `parallelStream` para la etapa CPU (parse + transform + validate) con el commonPool, y delegar `enrich` a un `CompletableFuture` con pool I/O dedicado. Esto evita la contención de hilos y maximiza el throughput bajo carga real.