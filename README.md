# <img alt="Data FAIR logo" src="https://cdn.jsdelivr.net/gh/data-fair/data-fair@master/ui/public/assets/logo.svg" width="40"> @data-fair/catalog-databricks

Databricks plugin for the Data Fair catalogs service.

Le catalogue parcourt les catalogues Unity Catalog, leurs schémas puis leurs tables et vues, et importe chaque table en CSV.
Si le champ `catalog` est renseigné dans la configuration, le catalogue démarre directement au niveau des schémas de ce catalogue.

La recherche filtre les résultats de la liste courante par nom. Les identifiants sont systématiquement entre backticks, donc les catalogues, schémas et tables contenant des caractères spéciaux sont supportés. Les colonnes du manifeste Databricks sont mappées vers le schéma data-fair (nombres, booléens, dates, horodatages) au moment de l'import, et les valeurs NULL sont préservées.

## Prérequis

- Un workspace Databricks avec Unity Catalog.
- Un jeton d'accès (idéalement appartenant à un service principal) avec les droits de lecture sur les tables, et `CAN USE` sur le SQL warehouse.
- Un SQL warehouse dédié à l'export, dont il faut renseigner l'identifiant.
- Si le workspace filtre les adresses IP, autoriser l'egress du service catalogs.

## Limites connues

- L'API Statement Execution plafonne un export à 100 GiB. Au-delà, l'import échoue explicitement plutôt que de tronquer silencieusement. Les tables plus grosses doivent être exportées par un autre moyen (par exemple `COPY INTO` vers un volume Unity Catalog).
- Le SQL warehouse peut mettre plusieurs minutes à démarrer ; le worker attend le résultat.
- Les types complexes (STRUCT, ARRAY, MAP, VARIANT) et binaires sont importés sous forme de chaînes.
- Seul l'import est supporté, pas la publication d'un jeu de données Data Fair vers Databricks.
- Seul Unity Catalog est supporté (pas le metastore Hive historique).
