# Día de laboratorio — paso a paso (copiar y pegar)

4 ordenadores Windows. Todo se escribe en el **terminal de IntelliJ (PowerShell)**, en la carpeta `stage_3`.
Los bloques se copian **enteros** con el botón de copiar de GitHub.

**Lo único que se escribe a mano:** las 4 IPs, **una sola vez**, en el paso 3.

| | Qué ejecuta |
|---|---|
| **PC1** | indexador + ingestión + búsqueda + **pasarela (Docker)** + **medidas** |
| **PC2** | indexador + ingestión + búsqueda |
| **PC3** | indexador + ingestión + búsqueda (se apaga en el fallo de 2 nodos) |
| **PC4** | indexador + ingestión + búsqueda (se apaga en los fallos) |

> 🔴 = esperar / comprobar antes de seguir · 🎥 = momento para el vídeo

---

## PASO 1 · Comprobar la red — LOS 4

**Pestaña 1** (en los 4 a la vez). Apuntad la IP que sale y dejadla abierta:

```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force; git checkout main; git pull
.\deploy\lab\check-network.ps1 listen
```

**Pestaña 2** (en los 4). Escribid las IPs de **los otros tres**:

```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force
.\deploy\lab\check-network.ps1 test IP_OTRO IP_OTRO IP_OTRO
```

🔴 Todo en verde `OK` en los 4 → seguir. Si sale `BLOCKED` → **otro laboratorio** (o, como administrador: `.\deploy\lab\check-network.ps1 firewall`).

🔴 Al terminar: **Ctrl+C en la pestaña 1** y cerrad las dos pestañas.

---

## PASO 2 · Compilar — LOS 4

```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force; git checkout main; git pull; .\mvnw.cmd -q package -DskipTests; git log --oneline -1
```

🔴 El mismo commit en los 4. **PC1:** abrir **Docker Desktop** y esperar a *Engine running*.

---

## PASO 3 · Configuración y corpus — LOS 4

Una persona escribe esta línea con las IPs reales (**PC1 primero**) y la manda por WhatsApp. Los 4 pegan **la misma**:

```powershell
.\deploy\lab\lab-env.ps1 -Design A -Nodes 4 -Ips IP_PC1,IP_PC2,IP_PC3,IP_PC4
```

Después, en los 4:

```powershell
.\deploy\lab\lab.ps1 corpus
foreach ($f in 101000, 102000) { java -cp indexing-service\target\indexing-service-1.0.0.jar com.zcj.indexing.tools.PrepareCorpus --datalake data/lab/datalake --books 200 --first-id $f --corpus "docs\benchmarks\stage3\corpus-$f-200.csv" }
```

🔴 El número largo (sha256) que imprime `lab.ps1 corpus` es **igual en los 4**.

---

## PASO 4 · Pasarela — SOLO PC1

```powershell
docker compose -f deploy\gateway\docker-compose.yml up -d --build
```

🔴 En el navegador del PC1: `http://localhost:8500/ui` (Consul) abre.

---

## PASO 5 · Arrancar los servicios — LOS 4

Cada ordenador abre **3 pestañas**. Copiad cada bloque en su pestaña (la IP se detecta sola):

**Pestaña A — indexador** (los 4 a la vez):
```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force; . .\deploy\lab\vars.ps1; .\deploy\lab\lab.ps1 index $MI_IP
```
🔴 Esperar unos 15 s hasta ver `acquired shard`.

**Pestaña B — ingestión:**
```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force; . .\deploy\lab\vars.ps1; .\deploy\lab\lab.ps1 ingest $MI_IP
```

**Pestaña C — búsqueda:**
```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force; . .\deploy\lab\vars.ps1; .\deploy\lab\lab.ps1 search $MI_IP
```

🔴 En `http://IP_PC1:8500/ui` el servicio **zcj-search** tiene **4 instancias en verde**.

---

## PASO 6 · Preparar el PC1 para medir — SOLO PC1

**Pestaña E — enrutado** (no cerrarla en toda la sesión):
```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force; . .\deploy\lab\vars.ps1; Watch-Routing
```

**Pestaña D — medidas:**
```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force; . .\deploy\lab\vars.ps1
```

---

## PASO 7 · 🎥 EMPEZAR A GRABAR — presentación (1 min)

Grabad la pantalla del PC1 (Win+G o OBS) y, si se puede, el móvil enfocando los 4 ordenadores.

1. Enseñar los 4 ordenadores con sus 3 pestañas arrancadas y decir la IP de cada uno.
2. PC1: `http://localhost:8500/ui` → zcj-search con 4 réplicas en verde.
3. PC1, **pestaña D**:
```powershell
curl.exe -i "$GATEWAY/api/search?q=darcy"; curl.exe "http://${GATEWAY_IP}:8081/routing"
```
(se ve `X-Served-By`: qué ordenador respondió).

---

## PASO 8 · Medidas diseño A, 4 ordenadores — PC1, pestaña D

Cada línea es **una repetición completa** (indexación → búsqueda → ingestión, unos 4–5 min). Lanzadlas de una en una:

```powershell
Rep 1
```
```powershell
Rep 2
```
```powershell
Rep 3
```

🔴 Al final de cada `Rep` sale `finished`. En el resumen de búsqueda: `http_errors` 0 y `inconsistent_queries` 0.

🎥 Grabad el final de `Rep 1`: dice cuántos libros hizo **cada ordenador** (las matrices nodo-tarea quedan guardadas).

---

## PASO 9 · 🎥 Prueba de fallo: cae 1 nodo (diseño A)

**PC1, pestaña D:**
```powershell
Now; Fault-Search 1
```

**PC1, pestaña nueva F** (a la vez):
```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force; . .\deploy\lab\vars.ps1; Fault-Ingest 1
```

**PC4**, unos **30 s después**, en una pestaña nueva (cae el nodo entero):
```powershell
(Get-Date).ToUniversalTime().ToString("HH:mm:ss"); taskkill /F /IM java.exe
```

🎥 PC1: la **pestaña E** muestra cómo la réplica del PC4 sale del enrutado; Consul la pone en rojo; la carga sigue sin errores.

**PC4**, unos **60 s después** del corte: volver a arrancar sus 3 pestañas (**paso 5**: A, B y C).

🎥 La pestaña E muestra que vuelve a entrar.

**PC1, pestaña D**, cuando termine `Fault-Ingest`:
```powershell
Fault-Check 1
```
🔴 Esperado: ningún libro perdido. Apuntad las horas que salieron en un `fault.txt`.

---

## PASO 10 · Prueba de fallo: caen 2 nodos (diseño A, prueba de límite)

Antes, empezar limpio — **LOS 4**: Ctrl+C en las 3 pestañas y pegar:
```powershell
.\deploy\lab\lab-env.ps1 -Design A -Nodes 4 -Ips IP_PC1,IP_PC2,IP_PC3,IP_PC4 -Tag f2
```
Volver a arrancar los servicios (**paso 5**) y, en el PC1, las pestañas D y E (**paso 6**).

Igual que el paso 9, pero con `Fault-Search 2`, `Fault-Ingest 2`, `Fault-Check 2`, y en el paso del corte **PC3 y PC4 a la vez** (contad 3, 2, 1):
```powershell
(Get-Date).ToUniversalTime().ToString("HH:mm:ss"); taskkill /F /IM java.exe
```
Se vuelven a arrancar a los ~45 s. Si se pierde algo, **es un resultado**: apuntadlo.

---

## PASO 11 · Diseño B (repetir 5 → 10)

**LOS 4**: Ctrl+C en todas las pestañas y pegar la línea del paso 3 cambiando `A` por `B`:
```powershell
.\deploy\lab\lab-env.ps1 -Design B -Nodes 4 -Ips IP_PC1,IP_PC2,IP_PC3,IP_PC4
```

**PC1** (Consul limpio):
```powershell
docker compose -f deploy\gateway\docker-compose.yml down; docker compose -f deploy\gateway\docker-compose.yml up -d
```

Repetir los **pasos 5, 6, 8, 9 y 10** (en el 10 usad `-Design B ... -Tag f2`).

🎥 Diseño B, para el vídeo, en la pestaña D: `curl.exe "http://${GATEWAY_IP}:7002/index/placement"` (qué ordenador guarda cada parte del índice).

**🎥 PARAR DE GRABAR** al terminar la prueba de fallo del diseño B.

---

## PASO 12 · Escalado: 3, 2 y 1 ordenadores (A y B)

Para cada configuración, **solo los ordenadores que participan** hacen Ctrl+C, pegan su línea y arrancan el **paso 5**. El resto se queda parado. **PC1**: `down` / `up -d` de la pasarela (como en el paso 11) y el **paso 6**.

| Configuración | Participan | Línea (los que participan) |
|---|---|---|
| 3 nodos | PC1, PC2, PC3 | `.\deploy\lab\lab-env.ps1 -Design A -Nodes 3 -Ips IP_PC1,IP_PC2,IP_PC3,IP_PC4` |
| 2 nodos | PC1, PC2 | `.\deploy\lab\lab-env.ps1 -Design A -Nodes 2 -Ips IP_PC1,IP_PC2,IP_PC3,IP_PC4` |
| 1 nodo | PC1 | `.\deploy\lab\lab-env.ps1 -Design A -Nodes 1 -Ips IP_PC1,IP_PC2,IP_PC3,IP_PC4` |

Luego en el PC1, pestaña D: `Rep 1`, `Rep 2`, `Rep 3` (si falta tiempo, solo `Rep 1`). Repetid con `-Design B`.

---

## PASO 13 · Guardar y subir — LOS 4 (de uno en uno)

```powershell
$D = "docs\benchmarks\stage3\lab-evidence\$env:COMPUTERNAME"; New-Item -ItemType Directory -Force $D | Out-Null; Copy-Item data\lab\evidence\* $D; Copy-Item data\lab\*.log $D; systeminfo | Select-String "Nombre del sistema operativo","Procesador","Memoria f" | Out-File "$D\hardware.txt"
```

**Solo PC1**, además:
```powershell
New-Item -ItemType Directory -Force "$D\gateway" | Out-Null; Copy-Item deploy\gateway\logs\* "$D\gateway"
```

Y subirlo (**de uno en uno**; si el push falla, repetir la línea):
```powershell
git add docs\benchmarks\stage3; git commit -m "Lab evidence of $env:COMPUTERNAME"; git pull --rebase; git push
```

---

## Si algo falla

| Problema | Solución |
|---|---|
| `BLOCKED` en el paso 1 | Red o firewall del laboratorio: otro laboratorio, o `check-network.ps1 firewall` como administrador |
| "running scripts is disabled" | Falta `Set-ExecutionPolicy -Scope Process Bypass -Force` en esa pestaña |
| `!! This computer's IP is not in LAB_IPS` | La línea del paso 3 tiene una IP mal: repetidla bien en los 4 |
| `Build first` | `.\mvnw.cmd -q package -DskipTests` |
| Puerto ocupado / *Address already in use* | `taskkill /F /IM java.exe` y volver a arrancar el paso 5 |
| La réplica no sale en Consul o sale en rojo | En su pestaña D: `curl.exe "http://${MI_IP}:7003/ready"` (dice el motivo) |
| La pasarela responde 503 | Ninguna réplica lista: revisar el paso 5 |
