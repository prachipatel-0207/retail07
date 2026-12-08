-- Dedicated project database only; never drops/replaces another database.
USE [master];
GO
IF DB_ID(N'RetailPS07') IS NULL
BEGIN
    CREATE DATABASE [RetailPS07];
    PRINT 'Created database RetailPS07.';
END
ELSE PRINT 'RetailPS07 exists; schema migration will verify project ownership.';
GO
