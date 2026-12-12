import { useState } from "react"
import { use } from "echarts/core"
import { HeatmapChart, ScatterChart } from "echarts/charts"
import { VisualMapComponent } from "echarts/components"
import { Plot } from "./predictions"
import { useApi } from "./use-api"
import { labels, type Dataset, type Study, type Result } from "./benchmarks"

use([HeatmapChart, ScatterChart, VisualMapComponent])
const palette = ["#bd2854", "#167d79", "#725293", "#da883e"]
const names: Record<string,string> = {
  gbt: "GBT", decision_tree: "Arbre", logistic_regression: "Logistique", random_forest: "Forêt",
  GBTRegressor: "GBT", DecisionTreeRegressor: "Arbre", LinearRegression: "Linéaire", RandomForestRegressor: "Forêt",
}
const short = (m: string) => names[m] ?? m
const round = (x: number | null) => x == null ? null : +x.toFixed(4)
const pct = (x: number) => +(100*x).toFixed(2)
const scopes = ["Spécialisé", "Global"]
type Values = (number | null)[]
type Bars = Record<string,Values>
function bars(categories: string[], values: Bars, unit = "", dual = false) {
  const axis = { type: "value", axisLabel: { formatter: "{value}" + unit } }
  return {
    color: palette, legend: { top: 0, itemWidth: 12, itemHeight: 10 },
    grid: { top: 54, left: 14, right: 18, bottom: 12, containLabel: true },
    xAxis: { type: "category", data: categories, axisLabel: { interval: 0, hideOverlap: true } },
    yAxis: dual ? [axis, { type: "value", splitLine: { show: false }, name: "R²" }] : axis,
    series: Object.entries(values).map(([name,data]) => ({
      type: "bar", name, data: data.map(round), yAxisIndex: dual && name === "R²" ? 1 : 0, barMaxWidth: 38,
      itemStyle: { borderRadius: [4,4,0,0] },
    })),
  }
}

export function DerivedChart({ result, study }: { result: Result; study: Study }) {
  const row = (format: string, factor = 1) => result.summaries.find(r => r.factor === factor && r.format === format)!
  const gain = (base?: number, value?: number) => base && value != null ? pct(1 - value/base) : null
  if (study === "stockage") return <Plot title="Espace économisé avec Parquet" note="Réduction de la taille médiane par rapport à chaque format."
    option={bars(["Avro", "ORC"], { "Gain (%)": ["avro","orc"].map(f => gain(row(f).metrics.bytes, row("parquet").metrics.bytes)) }, " %")} />
  if (study === "acces") return <Plot title="Gain de temps avec HBase" note="Référence Parquet · une valeur négative indique que HBase est plus lent."
    option={bars(["Cycle", "Historique", "Écriture", "Lecture totale"], { "Gain (%)": (["point_ms","history_ms","write_ms","full_ms"] as const)
      .map(k => gain(row("parquet").metrics[k],row("hbase").metrics[k])) }, " %")} />
  const series = ["parquet","hbase"].flatMap((f,i) => (["full_ms","write_ms"] as const).map((m,j) => ({
    name: labels[f] + (j ? " · écriture" : " · lecture"), type: "line", symbolSize: 8, color: palette[i],
    symbol: j ? "diamond" : "circle", lineStyle: { type: j ? "dashed" : "solid", width: 2 },
    data: [1,2,4].map(k => {
      const r = row(f,k), ms = r.metrics[m]
      return ms ? Math.round(1000*r.rows/ms) : null
    }),
  })))
  return <Plot title="Débit selon le volume" note="Lignes par seconde · lecture complète et écriture, d’après les temps médians."
    option={{ legend: { top: 0 }, grid: { top: 62, left: 68, right: 30, bottom: 32 },
      xAxis: { type: "category", data: ["×1", "×2", "×4"] }, yAxis: { type: "value" }, series }} />
}

function Choice({label, value, options, change}: {label:string; value:string; options: Record<string,string>; change:(s:string)=>void}) {
  return <label className="filter">{label}<select value={value} onChange={e => change(e.target.value)}>
    {Object.entries(options).map(([id,name]) => <option value={id} key={id}>{name}</option>)}
  </select></label>
}

type Timing = { model_name:string; dataset:string; train_time_sec:number|null; prediction_time_sec:number|null }
function Times({rows, note}: {rows: Timing[]; note:string}) {
  const title = "Comparaison des temps de calcul Spark ML"
  const values: Bars = {
    "Entraînement (s)": rows.map(r => r.train_time_sec),
    "Prédiction (s)": rows.map(r => r.prediction_time_sec),
  }
  const times = Object.values(values).flat().filter(t => t != null)
  if (!times.length) return <section className="dash-panel">
    <div className="dash-panel-title"><div><h2>{title}</h2><p>Durées non archivées pour cette sélection.</p></div></div>
  </section>
  const chart = bars(rows.map(r => short(r.model_name)), values)
  const long = times.some(t => String(t).length > 6)
  return <div className={long ? "timing-precise" : undefined} style={{ minWidth: 0 }}>
    <Plot title={title} note={note} option={{
      ...chart,
      grid: { ...chart.grid, top: long ? 175 : 60 },
      series: chart.series.map(series => ({
        ...series, data: values[series.name],
        label: {
          show: true, position: "top", fontSize: 11, distance: 6,
          rotate: long ? 80 : 0, align: long ? "left" : "center", verticalAlign: long ? "middle" : "bottom",
          formatter: ({value}: {value:number|null}) => value == null ? "" : String(value).replace(".", ",") + " s",
        },
      })),
    }}/>
  </div>
}

type ClassRow = Timing & { scope:string; phase:string; trial_id:string; threshold:number; is_best:boolean; precision:number; recall:number; f1_score:number; auc:number|null; tn:number; fp:number; fn:number; tp:number }
type ClassData = { validation:ClassRow[]; test:ClassRow[] }
function scores(rows:ClassRow[]) {
  const out:Bars = { Rappel:rows.map(r=>r.recall), Précision:rows.map(r=>r.precision), F1:rows.map(r=>r.f1_score) }
  if (rows.some(r=>r.auc!=null)) out.AUC = rows.map(r=>r.auc)
  return out
}
function Classification({data}: {data:ClassData}) {
  const [phase,setPhase] = useState("grid")
  const [level,setLevel] = useState("best")
  const [model,setModel] = useState("")
  const candidates = data.validation.filter(r=>r.phase===phase)
  const rows = candidates.filter(r=>level==="best" ? r.is_best : r.threshold===Number(level))
  const matrix = phase==="test" ? data.test : rows
  const selected = matrix.find(r=>(r.trial_id ?? r.scope)===model) ?? matrix[0]
  const choices = Object.fromEntries(matrix.map((r,i)=>[r.trial_id ?? r.scope, phase==="test" ? scopes[i]+" · "+short(r.model_name) : short(r.model_name)]))
  const thresholds = phase==="thresholds" ? Array.from(new Set(candidates.map(r=>r.threshold))).sort((a,b)=>a-b) : [0.5]
  const cells = [[0,0,selected.tn],[1,0,selected.fp],[0,1,selected.fn],[1,1,selected.tp]]
  return <>
    <div className="panel engine-filters">
      <Choice label="Phase de la matrice et des scores" value={phase} options={{grid:"Validation · hyperparamètres",thresholds:"Validation · seuils",global:"Validation · modèles globaux",test:"Test NASA · matrice finale"}}
        change={s=>{setPhase(s);setLevel("best");setModel("")}}/>
      {phase!=="grid" && phase!=="test" && <Choice label="Seuil de décision" value={level} change={setLevel}
        options={{best:"Seuils retenus",...Object.fromEntries(thresholds.map(t=>[String(t),pct(t)+" %"]))}}/>}
      <Choice label="Matrice de confusion" value={selected.trial_id ?? selected.scope} options={choices} change={setModel}/>
    </div>
    <div className="ml-grid">
      {phase==="test" ? <section className="dash-panel"><h2 className="section-label">Test NASA · dernier cycle</h2>
        <p className="trajectory-note">Seuls les deux modèles finaux sont évalués sur ce jeu. Leurs scores figurent dans le comparatif ci-dessous.</p>
        <p className="trajectory-note">{selected.tp} risques détectés sur {selected.tp+selected.fn} · {selected.fp} fausses alertes</p></section> :
        <Plot title="Algorithmes en validation" note={phase==="grid" ? "Configurations retenues · seuil 50 %." : "Scores par cycle · AUC non archivée pour cette phase."}
          option={bars(rows.map(r=>short(r.model_name)),scores(rows))}/>}
      <Plot title="Matrice de confusion" note={short(selected.model_name)+" · lignes réelles, colonnes prédites · "+(phase==="test"?"moteurs":"cycles · seuil "+pct(selected.threshold)+" %")}
        option={{tooltip:{trigger:"item",formatter:(p:{value:number[]})=>["Vrais négatifs","Faux positifs","Faux négatifs","Vrais positifs"][2*p.value[1]+p.value[0]]+" · "+p.value[2]},
          xAxis:{type:"category",data:["Non critique","Critique"]},yAxis:{type:"category",inverse:true,data:["Non critique","Critique"]},
          visualMap:{show:false,min:0,max:Math.max(...cells.map(c=>c[2])),inRange:{color:["#fff2f5","#ec89a9"]}},
          series:[{type:"heatmap",data:cells,label:{show:true,color:"#502135",fontSize:17,fontWeight:"bold"},itemStyle:{borderColor:"white",borderWidth:3}}]}}/>
      <Plot title="Spécialisé et global" note="Test NASA historique · un score par approche au dernier cycle."
        option={bars(scopes,scores(data.test))}/>
      <Times rows={rows} note="Validation · secondes par ajustement, sans cumul des seuils."/>
    </div>
  </>
}

type RegRow = Timing & { approach:string; feature_engineering:boolean; val_rmse:number; rmse:number; mae:number; r2:number; is_best_val:boolean; base_val_rmse:number|null; base_test_rmse:number|null; val_pred_sec:number; test_pred_sec:number }
type RegData = { metrics:RegRow[]; points:[string,number,number,number][] }
function Regression({data}:{data:RegData}) {
  const [phase,setPhase] = useState("test")
  const [approach,setApproach] = useState("A")
  const [variant,setVariant] = useState("171")
  const tuning = phase==="tuning"
  const validation = phase==="val"
  const enriched = tuning || variant==="171"
  const subset = data.metrics.filter(r=>r.feature_engineering===enriched)
  const rows = subset.filter(r=>r.approach===approach)
  const winners = subset.filter(r=>r.is_best_val)
  const points = data.points.filter(p=>p[0]===approach).map(([,x,y,id])=>[x,+y.toFixed(3),id])
  const low = Math.min(0,...points.map(p=>p[1]))
  const high = Math.ceil(Math.max(...points.flatMap(p=>p.slice(0,2)))/10)*10
  const values:Bars = tuning ? {"Avant · validation":rows.map(r=>r.base_val_rmse),"Après · validation":rows.map(r=>r.val_rmse),
    "Avant · test":rows.map(r=>r.base_test_rmse),"Après · test":rows.map(r=>r.rmse)} :
    validation ? {RMSE:rows.map(r=>r.val_rmse)} : {RMSE:rows.map(r=>r.rmse),MAE:rows.map(r=>r.mae),"R²":rows.map(r=>r.r2)}
  return <>
    <div className="panel engine-filters">
      <Choice label="Phase expérimentale" value={phase} change={setPhase} options={{test:"Test NASA",val:"Validation",tuning:"Avant / après optimisation"}}/>
      <Choice label="Approche des algorithmes" value={approach} change={setApproach} options={{A:"Spécialisée",B:"Globale"}}/>
      {!tuning && <Choice label="Variables" value={variant} change={setVariant} options={{"171":"171 · enrichies","24":"24 · brutes"}}/>}
    </div>
    <div className="ml-grid">
      <Plot title={tuning?"Optimisation · RMSE":"Comparaison des algorithmes"}
        note={tuning?"171 variables · erreurs en cycles.":validation?"RMSE en cycles · seule métrique de validation archivée.":"RMSE et MAE en cycles à gauche · R² à droite, valeurs négatives conservées."}
        option={bars(rows.map(r=>short(r.model_name)),values,"",!tuning&&!validation)}/>
      {enriched ? <Plot title="RUL réelle et prédite" note={"Test NASA · "+points.length+" moteurs · "+short(rows.find(r=>r.is_best_val)!.model_name)+" · diagonale idéale"}
        option={{tooltip:{trigger:"item",formatter:(p:{value:number[]})=>"Moteur "+p.value[2]+" · réelle "+p.value[0]+" · prédite "+p.value[1]},
          xAxis:{type:"value",name:"Réelle",nameLocation:"middle",nameGap:26,min:low,max:high},
          yAxis:{type:"value",name:"Prédite",min:low,max:high},
          series:[{type:"scatter",symbolSize:8,color:palette[1],data:points,
            markLine:{symbol:"none",silent:true,label:{show:false},lineStyle:{color:palette[0]},data:[[{coord:[low,low]},{coord:[high,high]}]]}}]}}/> :
        <p className="status">Les prédictions individuelles de test sont archivées uniquement pour les modèles à 171 variables.</p>}
      <Plot title="Spécialisé et global" note={"Gagnants sur validation · "+(validation?"RMSE de validation, globale pour B.":"test NASA · erreurs en cycles et R² à droite.")}
        option={bars(scopes,validation?{RMSE:winners.map(r=>r.val_rmse)}:
          {RMSE:winners.map(r=>r.rmse),MAE:winners.map(r=>r.mae),"R²":winners.map(r=>r.r2)},"",!validation)}/>
      <Times rows={rows.map(r=>({...r,prediction_time_sec:validation?r.val_pred_sec:r.test_pred_sec}))}
        note={"Modèles optimisés · prédiction sur "+(validation?"validation":"test")+" en secondes. "+(approach==="B"?"Entraînement commun aux quatre jeux.":"")}/>
    </div>
  </>
}

export function MLBenchmarks({dataset,task}:{dataset:Dataset;task:"Classification"|"Régression"}) {
  const kind = task==="Classification"?"classification":"regression"
  const {data,error} = useApi<ClassData|RegData>("/api/ml/benchmarks/"+kind+"/"+dataset)
  if (error) return <p role="alert" className="status">{error}</p>
  if (!data) return <p role="status" className="status">Lecture des résultats PostgreSQL…</p>
  return "validation" in data ? <Classification data={data}/> : <Regression data={data}/>
}
