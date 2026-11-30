# 📈 Datos Históricos — Bolsa de Valores de Caracas (BVC)

Base de datos pública y de actualización diaria automática del mercado de valores venezolano.  
Construida porque la BVC no ofrece un histórico consolidado accesible al público.

**Actualización:** Lunes a viernes, 6:00 AM (hora Venezuela)  
**Cobertura:** Desde el 1 de enero de 2024 en adelante
**Dashboard:** (https://carlosgleons.github.io/datos_bolsa_de_valores-_de-_caracas/)

**Fuente:** [bolsadecaracas.com](https://www.bolsadecaracas.com)

---

## 📂 Archivos disponibles

Todos los archivos están en la carpeta `/data/`. Puedes descargarlos directamente o consumirlos con código.

| Archivo | Contenido |
|---|---|
| [`precios_bs.csv`](data/precios_bs.csv) | Precios de cierre en Bolívares + índices (IBC, TC) |
| [`precios_usd.csv`](data/precios_usd.csv) | Precios de cierre convertidos a USD |
| [`operaciones.csv`](data/operaciones.csv) | Número de operaciones por ticker por día |
| [`cantidades.csv`](data/cantidades.csv) | Acciones negociadas por ticker por día |
| [`volumen_bs.csv`](data/volumen_bs.csv) | Volumen en Bolívares por ticker por día |
| [`volumen_usd.csv`](data/volumen_usd.csv) | Volumen en USD por ticker por día |

---

## 🔗 Acceso directo (URLs para scripts)

```
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/precios_bs.csv
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/precios_usd.csv
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/operaciones.csv
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/cantidades.csv
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/volumen_bs.csv
https://raw.githubusercontent.com/carlosgleons/datos_bolsa_de_valores-_de-_caracas/main/data/volumen_usd.csv
```

---

## 💻 Cómo usar los datos

### Excel / Google Sheets
Descarga el CSV directamente desde los links de arriba, o en Excel usa:  
`Datos → Obtener datos externos → Desde web` y pega la URL.

---

## 📊 Estructura de los datos

### Precios (precios_bs.csv y precios_usd.csv)

Formato **wide**: cada columna es un ticker, cada fila es un día.

```
Fecha       TC     IBC      ABC.A   BNC    BPV   ...
2024-01-02  36.5   1234.5   3.20    18.50  0.31  ...
2024-01-03  36.6   1238.1   3.20    18.50  0.31  ...
```

- `TC`: Tasa de cambio BCV (Bs/USD)
- `IBC`: Índice Bursátil de Capitalización
- `IF`: Índice Financiero
- `II`: Índice Industrial
- Los precios se llevan hacia adelante (**forward fill**) los días sin negociación. Un día solo cuenta como observación de precio si hubo operaciones.
- Precios en Bs con 4 decimales y en USD con 6 decimales, porque los precios ajustados hacia atrás pueden ser fracciones de bolívar.
- Precios ajustados por eventos corporativos (ver más abajo)

### Tickers incluidos

`ABC.A` `ALZ.B` `ARC.A` `ARC.B` `BNC` `BPV` `BVCC` `BVL` `CCR` `CGQ` `CIE` `CRM.A`  
`DOM` `EFE` `ENV` `FVI.A` `FVI.B` `FFV.B` `FNC` `GMC.B` `GZL` `GZL.A` `GZL.B`  
`ICP.B` `IMP.A` `IMP.B` `IVC.A` `IVC.B` `MPA` `MTC.B` `MVZ.A` `MVZ.B`  
`PER` `PGR` `PIV.A` `PIV.B` `PTN` `RFM` `RST` `RST.B` `SVS` `TDV.D` `TPG` `VNA.B` `BOU`

---

## ⚙️ Ajustes corporativos aplicados

Los precios y cantidades están **ajustados por eventos corporativos**: splits, contrasplits, dividendos en acciones y suscripciones de acciones (emisiones a precio menor al de mercado). Toda la serie queda expresada en la **base accionaria vigente hoy**, así que un precio de 2024 se puede comparar directamente con uno actual.

- **Fuente única:** [`eventos_corporativos.csv`](eventos_corporativos.csv). Cada fila trae fechas, acciones antes y después, precio de cierre y precio teórico publicado por la BVC, factor, nivel de confianza y enlace al hecho de importancia.
- **Apéndice legible:** [`data/APENDICE_EVENTOS_CORPORATIVOS.md`](data/APENDICE_EVENTOS_CORPORATIVOS.md), que se regenera en cada corrida.
- **Método:** `Factor = precio de cierre con derecho ÷ precio teórico ex-derecho`. Los precios anteriores a la *Fecha ex* (primera sesión después de la Fecha Límite de Transacción con Beneficio) se dividen por el factor. Las cantidades se multiplican por el mismo factor y el volumen en Bs no cambia. Si hay varios eventos, sus factores se acumulan.
- **Orden del ajuste:** primero se ajusta cada precio negociado y después se rellenan los días sin negociación. Así ningún precio viejo arrastrado cruza la fecha del evento sin ajustar.
- **No se ajustan los dividendos en efectivo**, porque la serie es de precio y no de retorno total.
- **Alertas:** [`data/alertas_saltos.csv`](data/alertas_saltos.csv) lista los saltos diarios mayores a ×2,5 que ningún evento registrado explica. Sirve para detectar eventos nuevos.

| Acción | Eventos aplicados (fecha ex) | Factor acumulado |
|---|---|---|
| BPV | Dividendos en acciones (11/04/2024, 26/04/2024, 20/01/2025, 23/07/2026, 20/11/2026), suscripciones (07/05/2024, 03/02/2025, 07/08/2026) y contrasplit 100:1 (19/10/2026) | 1,0805 |
| BNC | Dividendo 1×1 + canje 1.000:1 (13/01/2025), dividendos en acciones (02/07/2026, 20/08/2026) | 0,02 |
| ICP.B | Dividendo en acciones 3,3602×1 (14/02/2025) | 4,3602 |
| MTC.B | Suscripciones (07/04/2025, 11/11/2026) | 40,80 |
| FFV.B | Aumento de capital (26/01/2024) | 9,09 |
| BVCC | Suscripción (18/05/2026) | 1,0341 |
| VNA.B | Suscripción (02/07/2026) | 6,0453 |
| IVC.A / IVC.B | Suscripción (17/07/2026) | 1,0927 |
| ALZ.B | Suscripción (20/10/2026) | 127,21 |
| IMP.A / IMP.B | Suscripción (21/10/2026) | 18,26 / 212,31 |
| PTN | Dividendo en acciones 1×1 (26/10/2026) | 2 |

Para agregar un evento nuevo, se añade una fila a `eventos_corporativos.csv` con `Aplica_ajuste = SI` y en la próxima corrida se recalcula todo el histórico.

---

## 📝 Notas

- Los feriados venezolanos no se filtran explícitamente; los días sin datos de la BVC simplemente no generan archivo, y el precio del día anterior se mantiene (forward fill)
- El histórico de archivos `.dat` crudos **no** se sube al repositorio (están en `.gitignore`) para mantener el repo liviano
- Proyecto open source bajo licencia MIT

**Autor:** Carlos G. León | [LinkedIn](https://linkedin.com/in/carlosgleons)
