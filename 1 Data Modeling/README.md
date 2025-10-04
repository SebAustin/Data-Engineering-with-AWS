# Project 1: Data Modeling with Apache Cassandra

## Overview
This project demonstrates data modeling with Apache Cassandra for a music streaming application called Sparkify. The project involves creating an ETL pipeline to process event data and design Cassandra tables optimized for specific query patterns.

## Project Structure
```
1 Data Modeling/
├── event_data/                    # Raw event data files (30 CSV files)
│   ├── 2018-11-01-events.csv
│   ├── 2018-11-02-events.csv
│   └── ... (28 more files)
├── event_datafile_new.csv         # Processed consolidated data
├── images/                        # Screenshots and diagrams
│   └── image_event_datafile_new.jpg
└── Project_1B_ Project_Template.ipynb  # Main Jupyter notebook
```

## Data Source
The project uses event data from a music streaming application containing:
- **30 CSV files** with user activity logs from November 2018
- **6,821 total records** after processing
- **11 columns** including artist, song, user info, session data, and timestamps

## Data Schema
The processed data contains the following columns:
- `artist` - Name of the artist
- `firstName` - User's first name
- `gender` - User's gender
- `itemInSession` - Item number in the session
- `lastName` - User's last name
- `length` - Duration of the song in seconds
- `level` - User subscription level (paid/free)
- `location` - User's geographic location
- `sessionId` - Unique session identifier
- `song` - Song title
- `userId` - Unique user identifier

## ETL Pipeline

### 1. Data Preprocessing
- **Input**: 30 individual CSV files from `event_data/` directory
- **Process**: Consolidate all files into a single CSV file
- **Output**: `event_datafile_new.csv` with 6,821 records

### 2. Database Design
The project implements three Cassandra tables optimized for specific query patterns:

#### Table 1: `session_music_history`
- **Purpose**: Query songs by session and item number
- **Primary Key**: `(sessionId, itemInSession)`
- **Query**: Find specific song in session 338, item 4
- **Columns**: sessionId, itemInSession, artist, song, length

#### Table 2: `user_session_music`
- **Purpose**: Query user's session history with automatic sorting
- **Primary Key**: `((userId, sessionId), itemInSession)`
- **Query**: Get user's session history for userId=10, sessionId=182
- **Columns**: userId, sessionId, itemInSession, artist, song, firstName, lastName

#### Table 3: `song_listeners`
- **Purpose**: Find all users who listened to a specific song
- **Primary Key**: `(song, userId)`
- **Query**: Find users who listened to 'All Hands Against His Own'
- **Columns**: song, userId, firstName, lastName

## Key Design Principles

### 1. Query-Driven Design
- Tables are designed based on the queries they need to support
- Each table optimizes for a specific access pattern
- Avoids complex JOINs by denormalizing data

### 2. Partition Key Strategy
- **sessionId**: Groups all songs within a session
- **userId + sessionId**: Groups user's session data
- **song**: Groups all listeners of a specific song

### 3. Clustering Keys
- **itemInSession**: Maintains chronological order within sessions
- **userId**: Ensures uniqueness and enables efficient user lookup

## Sample Queries and Results

### Query 1: Session Music History
```sql
SELECT artist, song, length 
FROM session_music_history 
WHERE sessionId = 338 AND itemInSession = 4
```
**Result**: Faithless - "Music Matters (Mark Knight Dub)" - 495.31 seconds

### Query 2: User Session History
```sql
SELECT artist, song, firstName, lastName 
FROM user_session_music 
WHERE userId = 10 AND sessionId = 182
```
**Result**: 4 songs by Sylvie Cruz including "Keep On Keepin' On" by Down To The Bone

### Query 3: Song Listeners
```sql
SELECT firstName, lastName 
FROM song_listeners 
WHERE song = 'All Hands Against His Own'
```
**Result**: 3 users - Jacqueline Lynch, Tegan Levine, Sara Johnson

## Technical Implementation

### Dependencies
- `pandas` - Data manipulation
- `cassandra` - Database connectivity
- `csv` - File processing
- `glob` - File pattern matching

### Key Features
- **Error Handling**: Comprehensive exception handling for database operations
- **Data Validation**: Checks for data quality and record counts
- **Performance Optimization**: Uses appropriate data types and indexing
- **Cleanup**: Proper resource management and table cleanup

## Usage Instructions

1. **Prerequisites**:
   - Apache Cassandra running locally (127.0.0.1)
   - Python 3.x with required packages

2. **Setup**:
   ```bash
   pip install pandas cassandra-driver
   ```

3. **Execution**:
   - Run the Jupyter notebook cells in sequence
   - The notebook will process data and create tables automatically

4. **Verification**:
   - Check console output for success messages
   - Verify record counts and query results
   - Tables are automatically cleaned up after execution

## Data Quality Metrics
- **Total Records Processed**: 6,821
- **Data Completeness**: All required fields populated
- **Query Performance**: Optimized for specific access patterns
- **Data Integrity**: Proper primary key constraints and data types

## Lessons Learned
1. **Cassandra requires different thinking** compared to relational databases
2. **Query patterns drive table design** - design tables for queries, not normalization
3. **Denormalization is acceptable** when it improves query performance
4. **Partition keys are critical** for data distribution and query efficiency
5. **Clustering keys enable sorting** and efficient range queries

This project demonstrates the power of NoSQL data modeling for specific use cases where query patterns are well-defined and performance is critical.
