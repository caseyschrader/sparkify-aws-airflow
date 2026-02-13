class SqlQueries:
    songplay_table_insert = ("""
    SELECT
        md5(staging_events.sessionid::text || staging_events.ts::text) as playid,
        TIMESTAMP 'epoch' + staging_events.ts/1000 * interval '1 second' as start_time,
        staging_events.userid, 
        staging_events.level, 
        staging_songs.song_id, 
        staging_songs.artist_id, 
        staging_events.sessionid, 
        staging_events.location, 
        staging_events.useragent
    FROM staging_events
    LEFT JOIN staging_songs
        ON staging_events.song = staging_songs.title
        AND staging_events.artist = staging_songs.artist_name
        AND staging_events.length = staging_songs.duration
    WHERE staging_events.page = 'NextSong'
        AND staging_events.userid IS NOT NULL
    """)
    user_table_insert = ("""
    SELECT DISTINCT userid, firstname, lastname, gender, level
    FROM staging_events
    WHERE page='NextSong'
        AND userid IS NOT NULL
    """)

    song_table_insert = ("""
        SELECT distinct song_id, title, artist_id, year, duration
        FROM staging_songs
        WHERE song_id IS NOT NULL
    """)

    artist_table_insert = ("""
        SELECT distinct artist_id, artist_name, artist_location, artist_latitude, artist_longitude
        FROM staging_songs
        WHERE artist_id IS NOT NULL
    """)

    time_table_insert = ("""
        SELECT start_time, extract(hour from start_time), extract(day from start_time), extract(week from start_time), 
               extract(month from start_time), extract(year from start_time), extract(dayofweek from start_time)
        FROM songplays
    """)