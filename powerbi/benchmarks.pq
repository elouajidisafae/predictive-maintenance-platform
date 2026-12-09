// Remplacer le chemin de DossierBenchmarks par celui de votre dépôt.
let
    DossierBenchmarks = "C:\Users\safae\predictive-maintenance-platform\docs\resultats-benchmarks",
    Jeux = {"FD001", "FD002", "FD003", "FD004"},
    Etudes = {"stockage", "acces", "scalabilite"},
    Colonnes = {
        "factor", "repetition", "rows", "format", "bytes", "write_ms",
        "read_ms", "query_ms", "point_ms", "history_ms", "full_ms"
    },
    Lire = (Etude as text, Jeu as text) as table =>
        let
            Chemin = DossierBenchmarks & "\" & Etude & "\" & Jeu & ".csv",
            Source = Csv.Document(File.Contents(Chemin), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
            Entetes = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
            AvecFacteur = if Etude = "stockage" then Table.AddColumn(Entetes, "factor", each 1) else Entetes,
            Harmonisee = Table.SelectColumns(AvecFacteur, Colonnes, MissingField.UseNull),
            AvecJeu = Table.AddColumn(Harmonisee, "Jeu", each Jeu, type text),
            AvecEtude = Table.AddColumn(AvecJeu, "Étude", each Etude, type text)
        in
            AvecEtude,
    Mesures = Table.Combine(List.Combine(List.Transform(Etudes, (Etude) =>
        List.Transform(Jeux, (Jeu) => Lire(Etude, Jeu))))),
    Types = Table.TransformColumnTypes(Mesures, {
        {"factor", Int64.Type}, {"repetition", Int64.Type}, {"rows", Int64.Type},
        {"format", type text}, {"bytes", Int64.Type}, {"write_ms", type number},
        {"read_ms", type number}, {"query_ms", type number}, {"point_ms", type number},
        {"history_ms", type number}, {"full_ms", type number}, {"Jeu", type text}, {"Étude", type text}
    }, "en-US"),
    Formats = Table.TransformColumns(Types, {{"format", each
        if _ = "avro" then "Avro" else if _ = "orc" then "ORC"
        else if _ = "parquet" then "Parquet" else if _ = "hbase" then "HBase"
        else _, type text}}),
    Resultat = Table.RenameColumns(Formats, {
        {"format", "Format"}, {"factor", "Facteur"}, {"rows", "Lignes"},
        {"repetition", "Répétition"}
    })
in
    Resultat
