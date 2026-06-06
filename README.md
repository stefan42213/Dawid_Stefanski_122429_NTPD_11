# Laboratorium 11 -- Przetwarzanie strumieniowe danych w Apache Spark Structured Streaming

> **Politechnika Bydgoska im. Jana i Jędrzeja Śniadeckich**  
> Wydział Telekomunikacji, Informatyki i Elektrotechniki  
> Przedmiot: *Nowoczesne Technologie Przetwarzania Danych*

---

## Cel ćwiczenia

Celem ćwiczenia było praktyczne poznanie przetwarzania strumieniowego danych w Apache Spark Structured Streaming, utworzenie strumieniowego DataFrame, wykonanie transformacji i agregacji na danych w czasie rzeczywistym, wykorzystanie okien czasowych, watermarkingu, checkpointingu oraz zapis wyników przetwarzania.

## Struktura projektu

```
zad11/
├── data/
│   ├── input_stream/          # pliki wejściowe (generowane dynamicznie)
│   └── output_stream/         # wyniki przetwarzania w Parquet
├── checkpoints/
│   └── lab11/                 # dane checkpointów Sparka
├── generate_data.py           # generator danych strumieniowych CSV (zad 3 na 5)
├── spark_streaming_job.py     # główny kod przetwarzający strumień
├── requirements.txt           # plik zależności
└── README.md                  # niniejsze sprawozdanie
```

---

## Zadanie 1: Przygotowanie środowiska

**Wersja Spark/PySpark:** Skrypt uruchamiany lokalnie wykorzystuje zainstalowaną wersję Spark (zazwyczaj 3.5.x zależnie od użytej wirtualnej dystrybucji Python).

**Sposób uruchomienia aplikacji:**  
Aplikację Spark tworzymy i uruchamiamy poprzez `SparkSession.builder`. Do testowania całości należy w jednym oknie konsoli uruchomić generator danych, a w drugim aplikację przetwarzającą:
1. Uruchomienie generatora (dodającego pliki co kilka sekund do folderu `data/input_stream`):
   ```bash
   python generate_data.py
   ```
2. Uruchomienie aplikacji analizującej:
   ```bash
   python spark_streaming_job.py
   ```

## Zadanie 2: Strumieniowe wczytywanie danych

Użyto mechanizmu `spark.readStream`. Wynik wywołania `df.isStreaming` potwierdza poprawność.

**Schemat utworzonego DataFrame:**
```text
root
 |-- event_time: string (nullable = true)
 |-- user_id: string (nullable = true)
 |-- category: string (nullable = true)
 |-- amount: double (nullable = true)
 |-- status: string (nullable = true)
```

Następnie kolumna `event_time` ulega konwersji na format timestamp do późniejszego zastosowania okien czasowych.

## Zadanie 3: Transformacje i agregacje strumieniowe

W ramach zadania aplikacja agreguje dane poprzez odfiltrowanie ze `status == "paid"` i grupowanie ich za pomocą kolumny `category`.
Dane strumieniowe są wypisywane do konsoli za pomocą `format("console")` z zastosowaniem `outputMode("complete")`.

**Zadanie na ocenę 5:** Opracowano plik `generate_data.py`, który tworzy symulowane, strumieniowe rekordy CSV, dodając nowe paczki danych podczas działania Sparka, udowadniając w ten sposób zdolność Sparka do przetwarzania nowych danych bez restartu środowiska.

## Zadanie 4: Okna czasowe i watermarking

Rozbudowano kod o okno czasowe (10 min) na kolumnie `event_time` wraz z watermarkingiem (opóźnienie do 10 min).

**Różnice:**
- **Czas zdarzenia (Event Time):** To rzeczywisty czas wystąpienia zdarzenia w zewnętrznym systemie (np. wygenerowania transakcji), zaszyty w przesyłanych danych (np. kolumnie CSV).
- **Czas przetwarzania (Processing Time):** Czas, w którym rekord dociera do maszyny / węzła Sparka i jest poddawany obliczeniom.
- **Watermarking:** Służy on do obsługi "spóźnionych" (late) rekordów. Określa jak długo wstecz na podstawie `Event Time` Spark powinien utrzymać w pamięci stan agregacji. Przykładowo, watermarking na poziomie 10 min gwarantuje, że dane opóźnione do 10 min będą brane pod uwagę i wpłyną na agregaty, ale dane przychodzące po przekroczeniu tego progu czasowego są odrzucane w celu redukcji obciążenia i zapewnienia determinizmu zamknięcia okna.

**Okna stałe (Tumbling) vs Przesuwne (Sliding) (Zadanie na ocenę 5):**
- **Stałe okna:** Okna czasowe mają stały rozmiar oraz nie zazębiają się. Rekord z 10:05 zawsze trafia tylko do okna np. `10:00 - 10:10`. W naszym kodzie zadania użyliśmy `window(col("event_time"), "10 minutes")`, co jest oknem stałym.
- **Przesuwne okna:** Pozwalają oknom zachodzić na siebie, jeśli np. zdefiniujemy `window(col("event_time"), "10 minutes", "5 minutes")`. Wtedy rekord o czasie `10:05` bierze udział zarazem w oknie `10:00 - 10:10`, jak i `10:05 - 10:15`. Wyniki agregacji są tu zwielokrotnione do każdego przedziału pokrywającego zdarzenie.

## Zadanie 5: Zapis wyników i checkpointing

Zapis w trybie strumieniowym (jako wynik agregacji w czasie) z włączoną kontrolą punktów przywracania stanu:
- **Batch vs Streaming:** Zwykłe (batch) aplikacje wczytują komplet danych od razu i po zakończeniu pracy kończą cykl. Streaming działa ciągle lub po interwałach na nadchodzącym kawałku pliku lub buforu informacyjnego, na bieżąco uzupełniając / aktualizując pliki wynikowe w trybach outputu.
- **Tryby zapisu:**
  - `append` - Pozwala na doklejanie (tylko nowe wiersze) danych bez zmian już przetworzonych. Przydatny w szczególności gdy stosuje się *Watermarking*, a stan danego okna po jego bezpowrotnym zakończeniu ląduje ostatecznie w docelowej bazie.
  - `update` - Nadpisuje konkretne wiersze / w rezultacie wypuszcza tylko te klucze wyników zagregowanych, których agregaty uległy modyfikacji w danej iteracji mikropaczki.
  - `complete` - Przy każdym nowym cyklu mikropaczki stream emituje pełną nową / zastąpioną tabelę wynikową stanową. Możliwy do wyjść wspierających np. logowanie w oknie czy tablice konsolowe w mniejszych agregacjach.
- **Checkpointing a zwykły zapis wyników:** W streaming`u checkpoint zapisuje wewnętrzny status operatorów, pliki logów (offsety plików czytanych z `data/input_stream`), dzięki czemu po zatrzymaniu skryptu z powodu np. wyłączenia, po wznowieniu działania Spark zacznie czytać dane wejściowe dokładnie w miejscu awarii. Bez folderu checkpointu powielałby to. 

W skrypcie wykorzystano zapis w formacie `.parquet`, a następnie uruchomiono jako Batch `spark.read.parquet()` na potrzeby weryfikacji i wyświetlenia zrzuconych partii danych z zamkniętych okien czasowych.
