# TP Spark SQL - Analyse des locations de velos

Contexte : analyser l'usage d'un systeme de velos en libre-service avec Spark SQL.

## Jeu de donnees

Structure :

`rental_id,user_id,age,gender,start_time,end_time,start_station,end_station,duration_minutes,price`

## 1. Chargement et exploration des donnees

### 1.1 Charger le CSV dans un DataFrame Spark

```java
Dataset<Row> bikeDF = spark.read()
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("hdfs://namenode:8020/input-data/bike_sharing.csv");
```

![Chargement du CSV](screenshots/load-csv.png)

### 1.2 Afficher le schema

```java
bikeDF.printSchema();
```

![Schema du DataFrame](screenshots/schema.png)

### 1.3 Afficher les 5 premieres lignes

```java
bikeDF.show(5);
```

![Premieres lignes](screenshots/first-5-rows.png)

### 1.4 Nombre total de locations

```java
long totalRentals = bikeDF.count();
System.out.println("1.4 Nombre total de locations: " + totalRentals + "\n");
```

![Nombre total de locations](screenshots/total-rentals.png)

## 2. Creer une vue temporaire

### 2.1 Creer la vue SQL `bike_rentals_view`

```java
bikeDF.createOrReplaceTempView("bike_rentals_view");
```

Aucune sortie directe ; la capture suivante montre une requete executee sur cette vue.

![Vue temporaire utilisee](screenshots/rentals-over-30.png)

## 3. Requetes SQL de base

### 3.1 Locations de plus de 30 minutes

```java
Dataset<Row> longRentals = spark.sql(
        "SELECT * FROM bike_rentals_view WHERE duration_minutes > 30"
);
longRentals.show();
```

![Locations > 30 minutes](screenshots/rentals-over-30.png)

### 3.2 Locations demarrant a "Station A"

```java
Dataset<Row> stationARentals = spark.sql(
        "SELECT * FROM bike_rentals_view WHERE start_station = 'Station A'"
);
stationARentals.show();
```

![Locations a Station A](screenshots/rentals-station-a.png)

### 3.3 Revenu total

```java
Dataset<Row> totalRevenue = spark.sql(
        "SELECT SUM(price) as total_revenue FROM bike_rentals_view"
);
totalRevenue.show();
```

![Revenu total](screenshots/total-revenue.png)

## 4. Requetes d'aggregation

### 4.1 Nombre de locations par station de depart

```java
Dataset<Row> rentalsByStation = spark.sql(
        "SELECT start_station, COUNT(*) as rental_count " +
                "FROM bike_rentals_view " +
                "GROUP BY start_station " +
                "ORDER BY rental_count DESC"
);
rentalsByStation.show();
```

![Locations par station de depart](screenshots/rentals-by-start-station.png)

### 4.2 Duree moyenne par station de depart

```java
Dataset<Row> avgDurationByStation = spark.sql(
        "SELECT start_station, " +
                "ROUND(AVG(duration_minutes), 2) as avg_duration_minutes " +
                "FROM bike_rentals_view " +
                "GROUP BY start_station " +
                "ORDER BY avg_duration_minutes DESC"
);
avgDurationByStation.show();
```

![Duree moyenne par station](screenshots/avg-duration-by-station.png)

### 4.3 Station avec le plus grand nombre de locations

```java
Dataset<Row> topStation = spark.sql(
        "SELECT start_station, COUNT(*) as rental_count " +
                "FROM bike_rentals_view " +
                "GROUP BY start_station " +
                "ORDER BY rental_count DESC " +
                "LIMIT 1"
);
topStation.show();
```

![Station la plus demandee](screenshots/top-start-station.png)

## 5. Analyse temporelle

### 5.1 Extraire l'heure de `start_time`

```java
Dataset<Row> withHour = spark.sql(
        "SELECT rental_id, start_time, " +
                "HOUR(start_time) as rental_hour " +
                "FROM bike_rentals_view"
);
withHour.show(5);
```

![Extraction de l'heure](screenshots/rental-hour-extract.png)

### 5.2 Locations par heure (heures de pointe)

```java
Dataset<Row> rentalsByHour = spark.sql(
        "SELECT HOUR(start_time) as hour, " +
                "COUNT(*) as rental_count " +
                "FROM bike_rentals_view " +
                "GROUP BY HOUR(start_time) " +
                "ORDER BY hour"
);
rentalsByHour.show();
```

![Locations par heure](screenshots/rentals-by-hour.png)

### 5.3 Station la plus populaire le matin (7-12)

```java
Dataset<Row> morningPopular = spark.sql(
        "SELECT start_station, COUNT(*) as rental_count " +
                "FROM bike_rentals_view " +
                "WHERE HOUR(start_time) >= 7 AND HOUR(start_time) <= 12 " +
                "GROUP BY start_station " +
                "ORDER BY rental_count DESC " +
                "LIMIT 1"
);
morningPopular.show();
```

![Station la plus populaire le matin](screenshots/morning-top-station.png)

## 6. Analyse du comportement des utilisateurs

### 6.1 Age moyen des utilisateurs

```java
Dataset<Row> avgAge = spark.sql(
        "SELECT ROUND(AVG(age), 2) as average_age " +
                "FROM bike_rentals_view"
);
avgAge.show();
```

![Age moyen](screenshots/average-age.png)

### 6.2 Nombre d'utilisateurs par genre

```java
Dataset<Row> usersByGender = spark.sql(
        "SELECT gender, COUNT(*) as user_count " +
                "FROM bike_rentals_view " +
                "GROUP BY gender"
);
usersByGender.show();
```

![Utilisateurs par genre](screenshots/users-by-gender.png)

### 6.3 Tranche d'age la plus active

```java
Dataset<Row> ageGroups = spark.sql(
        "SELECT " +
                "CASE " +
                "    WHEN age BETWEEN 18 AND 30 THEN '18-30' " +
                "    WHEN age BETWEEN 31 AND 40 THEN '31-40' " +
                "    WHEN age BETWEEN 41 AND 50 THEN '41-50' " +
                "    WHEN age >= 51 THEN '51+' " +
                "    ELSE 'Other' " +
                "END as age_group, " +
                "COUNT(*) as rental_count " +
                "FROM bike_rentals_view " +
                "GROUP BY age_group " +
                "ORDER BY rental_count DESC"
);
ageGroups.show();
```

![Repartition par tranche d'age](screenshots/age-groups.png)
