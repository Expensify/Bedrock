#include <libstuff/JSON/Utils.h>
#include <arpa/inet.h>
#include <cstring>
#include <sys/wait.h>
#include <unistd.h>

#include <libstuff/libstuff.h>
#include <libstuff/SData.h>
#include <libstuff/SHTTPResponseParser.h>
#include <libstuff/SQResult.h>
#include <libstuff/SRandom.h>
#include <libstuff/SThread.h>
#include <sqlitecluster/SQLite.h>
#include <test/lib/BedrockTester.h>

struct TempDBFile
{
    char filename[17] = "br_sync_dbXXXXXX";
    TempDBFile()
    {
        int fd = mkstemp(filename);
        close(fd);
    }

    ~TempDBFile()
    {
        unlink(filename);
    }
};

struct LibStuff : tpunit::TestFixture
{
    LibStuff() : tpunit::TestFixture(true, "LibStuff",
                                     TEST(LibStuff::testEncryptDecrpyt),
                                     TEST(LibStuff::testSHash),
                                     TEST(LibStuff::testBase64),
                                     TEST(LibStuff::testSHMACSHA1),
                                     TEST(LibStuff::testSHMACSHA256),
                                     TEST(LibStuff::testJSONDecode),
                                     TEST(LibStuff::testJSON),
                                     TEST(LibStuff::testEscapeUnescape),
                                     TEST(LibStuff::testTrim),
                                     TEST(LibStuff::testCollapse),
                                     TEST(LibStuff::testStrip),
                                     TEST(LibStuff::testChunkedEncoding),
                                     TEST(LibStuff::testIncrementalChunkedResponse),
                                     TEST(LibStuff::testHTTPResponseBodyFraming),
                                     TEST(LibStuff::testHTTPResponseWithoutBody),
                                     TEST(LibStuff::testInternalResponseBody),
                                     TEST(LibStuff::testDaysInMonth),
                                     TEST(LibStuff::testGZip),
                                     TEST(LibStuff::testConstantTimeEquals),
                                     TEST(LibStuff::testParseIntegerList),
                                     TEST(LibStuff::testSParseList),
                                     TEST(LibStuff::testSData),
                                     TEST(LibStuff::testSTable),
                                     TEST(LibStuff::testFileIO),
                                     TEST(LibStuff::testSQ),
                                     TEST(LibStuff::testSQList),
                                     TEST(LibStuff::testRandom),
                                     TEST(LibStuff::testHexConversion),
                                     TEST(LibStuff::testBase32Conversion),
                                     TEST(LibStuff::testContains),
                                     TEST(LibStuff::testStringViewConcatenation),
                                     TEST(LibStuff::testSIEquals),
                                     TEST(LibStuff::testSStartsWith),
                                     TEST(LibStuff::testFirstOfMonth),
                                     TEST(LibStuff::SREMatchTest),
                                     TEST(LibStuff::SREReplaceTest),
                                     TEST(LibStuff::testSReplace),
                                     TEST(LibStuff::testSReplaceAll),
                                     TEST(LibStuff::testSReplaceAllBut),
                                     TEST(LibStuff::SQResultTest),
                                     TEST(LibStuff::testReturningClause),
                                     TEST(LibStuff::testSQueryBoundParameters),
                                     TEST(LibStuff::testSQueryBoundParameterInjections),
                                     TEST(LibStuff::testReadRejectsWrites),
                                     TEST(LibStuff::testInterruptedWriteAllowsNonDeterministicReads),
                                     TEST(LibStuff::testOpenWaitsForDatabaseLock),
                                     TEST(LibStuff::testTerminationWhileWaitingForDatabaseLockExitsCleanly),
                                     TEST(LibStuff::SRedactSensitiveValuesTest),
                                     TEST(LibStuff::SComposeHTTPTest),
                                     TEST(LibStuff::testEncodeDecodeURIComponent),
                                     TEST(LibStuff::testSGetPeerNamePreservesErrno),
                                     TEST(LibStuff::testResolveHost),
                                     TEST(LibStuff::testAutoThreadPrefixRestoresPreviousValues)
    )
    {
    }

    void testAutoThreadPrefixRestoresPreviousValues()
    {
        // `SAUTOPREFIX` in a self-contained block must restore all three thread-locals at the closing brace, which is
        // what lets a caller set a prefix for one branch without leaking it into the rest of the scope.
        const string originalPrefix = SThreadLogPrefix;
        const string originalParam = SThreadLogParam;
        const string originalCommand = SThreadLogCommand;

        {
            SData outerRequest("outerCommand");
            outerRequest["requestID"] = "outer1";
            outerRequest["logParam"] = "outer@example.com";
            SAUTOPREFIX(outerRequest);
            ASSERT_EQUAL(SThreadLogPrefix, "outer1");
            ASSERT_EQUAL(SThreadLogParam, "outer@example.com");
            ASSERT_EQUAL(SThreadLogCommand, "outerCommand");

            {
                SData innerRequest("innerCommand");
                innerRequest["requestID"] = "inner1";
                innerRequest["logParam"] = "inner@example.com";
                SAUTOPREFIX(innerRequest);
                ASSERT_EQUAL(SThreadLogPrefix, "inner1");
                ASSERT_EQUAL(SThreadLogParam, "inner@example.com");
                ASSERT_EQUAL(SThreadLogCommand, "innerCommand");
            }

            // The inner block reverts to the outer values, not to the defaults.
            ASSERT_EQUAL(SThreadLogPrefix, "outer1");
            ASSERT_EQUAL(SThreadLogParam, "outer@example.com");
            ASSERT_EQUAL(SThreadLogCommand, "outerCommand");

            // A request with no `requestID` or `logParam` applies the defaults, then still reverts to the outer values.
            {
                SAUTOPREFIX(SData("noHeaders"));
                ASSERT_EQUAL(SThreadLogPrefix, "xxxxxx");
                ASSERT_EQUAL(SThreadLogParam, "we@dont.know");
                ASSERT_EQUAL(SThreadLogCommand, "noHeaders");
            }
            ASSERT_EQUAL(SThreadLogPrefix, "outer1");
            ASSERT_EQUAL(SThreadLogParam, "outer@example.com");
            ASSERT_EQUAL(SThreadLogCommand, "outerCommand");

            // The `requestID` overload leaves `SThreadLogCommand` alone while it's in scope.
            {
                SAUTOPREFIX("sub1"s);
                ASSERT_EQUAL(SThreadLogPrefix, "sub1");
                ASSERT_EQUAL(SThreadLogParam, "we@dont.know");
                ASSERT_EQUAL(SThreadLogCommand, "outerCommand");
            }
            ASSERT_EQUAL(SThreadLogPrefix, "outer1");
            ASSERT_EQUAL(SThreadLogParam, "outer@example.com");
            ASSERT_EQUAL(SThreadLogCommand, "outerCommand");
        }

        ASSERT_EQUAL(SThreadLogPrefix, originalPrefix);
        ASSERT_EQUAL(SThreadLogParam, originalParam);
        ASSERT_EQUAL(SThreadLogCommand, originalCommand);
    }

    void testEncryptDecrpyt()
    {
        string iv = "58fae8d18b6fe8ed";
        const string key = "44e8ff3f0e0e5323e953ac91685a62e0";
        string clearText = "Encrypt this message.";
        const string encrypted = SAESEncrypt(clearText, iv, key);
        const string decrypted = SAESDecrypt(encrypted, iv, key);
        ASSERT_TRUE(clearText != encrypted);
        ASSERT_EQUAL(clearText, decrypted);

        // A fixed ciphertext, so changing the crypto library can't silently break data that is already stored.
        const string storedCiphertext = SStrFromHex("712A615D0A6E74AEB63C66A11B11B20EA166014DB80AB38438617B238D9AF757");
        ASSERT_EQUAL(encrypted, storedCiphertext);
        ASSERT_EQUAL(SAESDecrypt(storedCiphertext, iv, key), clearText);
    }

    void testSHash()
    {
        ASSERT_EQUAL(SToHex(SHashSHA1("")), "DA39A3EE5E6B4B0D3255BFEF95601890AFD80709");
        ASSERT_EQUAL(SToHex(SHashSHA1("abc")), "A9993E364706816ABA3E25717850C26C9CD0D89D");
        ASSERT_EQUAL(SToHex(SHashSHA256("")), "E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855");
        ASSERT_EQUAL(SToHex(SHashSHA256("abc")), "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD");
    }

    void testBase64()
    {
        // Test vectors from RFC 4648.
        const vector<pair<string, string>> vectors = {{"", ""}, {"f", "Zg=="}, {"fo", "Zm8="}, {"foo", "Zm9v"}, {"foob", "Zm9vYg=="}, {"fooba", "Zm9vYmE="}, {"foobar", "Zm9vYmFy"}};
        for (const auto& [decoded, encoded] : vectors) {
            ASSERT_EQUAL(SEncodeBase64(decoded), encoded);
            ASSERT_EQUAL(SDecodeBase64(encoded), decoded);
            ASSERT_EQUAL(SVerifyBase64(encoded), !decoded.empty());
        }
        const string allBytes = [] {
            string bytes;
            for (int byte = 0; byte < 256; byte++) {
                bytes += static_cast<char>(byte);
            }
            return bytes;
        }();
        ASSERT_EQUAL(SDecodeBase64(SEncodeBase64(allBytes)), allBytes);

        // Whitespace anywhere is ignored.
        ASSERT_EQUAL(SDecodeBase64("Zm9v\nYmFy"), "foobar");
        ASSERT_EQUAL(SDecodeBase64("  Zm 9v\t\r\nYmFy  "), "foobar");
        ASSERT_TRUE(SVerifyBase64("Zm9v\r\nYmFy"));

        // Data after the padding is rejected, including when it starts in a later chunk.
        const string paddedChunk = SEncodeBase64(string(3070, 'x'));
        ASSERT_EQUAL(paddedChunk.size(), 4096);
        ASSERT_TRUE(SVerifyBase64(paddedChunk + "\n"));
        ASSERT_FALSE(SVerifyBase64(paddedChunk + "Zm9v"));

        for (const string& invalid : {"\n", "Zg", "Z===", "Zg=A", "Zg==Zm9v", "Zm9!", "Zm9v-YmFy", "\xC3\xA9Zg="}) {
            ASSERT_FALSE(SVerifyBase64(invalid));
            ASSERT_EQUAL(SDecodeBase64(invalid), "");
        }
    }

    void testSHMACSHA1()
    {
        ASSERT_EQUAL(SToHex(SHMACSHA1("", "")), "FBDB1D1B18AA6C08324B7D64B71FB76370690E1D");
        ASSERT_EQUAL(SToHex(SHMACSHA1("key", "The quick brown fox jumps over the lazy dog")),
                     "DE7C9B85B8B78AA6BC8A7A36F70A90701C9DB4D9");
    }

    void testSHMACSHA256()
    {
        ASSERT_EQUAL(SToHex(SHMACSHA256("", "")), "B613679A0814D9EC772F95D778C35FC5FF1697C493715653C6C712144292C5AD");
        ASSERT_EQUAL(SToHex(SHMACSHA256("key", "Only a Sith deals in absolutes")), "524C9B1C0B6E9F47F10041A429FCB2C880129F940DC9E41F31267E0909D46845");
    }

    void testJSONDecode()
    {
        const string& sampleJson = SFileLoad("sample_data/lottoNumbers.json");
        ASSERT_FALSE(sampleJson.empty());

        const auto obj = JSON::Value::parse(sampleJson);
        const auto& metaData = obj["meta"];
        const auto& view = metaData["view"];
        ASSERT_EQUAL(obj["top"].getString(), "top level attribute");
        ASSERT_TRUE(metaData["null_attribute"].isNull());
        ASSERT_EQUAL(view["name"].getString(), "Lottery Mega Millions Winning Numbers: Beginning 2002");
    }

    void testJSON()
    {
        // Floating point value tests
        ASSERT_EQUAL(SToJSON("{\"imAFloat\":0.0000}"), "{\"imAFloat\":0.0000}");
        ASSERT_EQUAL(SToJSON("{\"imAFloat\":-0.23456789}"), "{\"imAFloat\":-0.23456789}");
        ASSERT_EQUAL(SToJSON("{\"imAFloat\":-123456789.23456789}"), "{\"imAFloat\":-123456789.23456789}");
        ASSERT_EQUAL(SToJSON("{\"object\":{\"imAFloat\":1.00}}"), "{\"object\":{\"imAFloat\":1.00}}");

        STable testFloats;
        testFloats["imAFloat"] = (double) 0.000;
        string returnVal = SComposeJSONObject(testFloats);
        ASSERT_EQUAL(returnVal, "{\"imAFloat\":0.000000}");

        // Scientific notation tests
        ASSERT_EQUAL(SToJSON("{\"science\":1.5e-8}"), "{\"science\":1.5e-8}");
        ASSERT_EQUAL(SToJSON("{\"science\":-1.5e-30}"), "{\"science\":-1.5e-30}");
        ASSERT_EQUAL(SToJSON("{\"science\":1e58}"), "{\"science\":1e58}");
        ASSERT_EQUAL(SToJSON("{\"science\":9e+61}"), "{\"science\":9e+61}");
        ASSERT_EQUAL(SToJSON("{\"science\":1E+99}"), "{\"science\":1E+99}");

        STable innerObject0, innerObject1;
        JSON::Value innerObject0Verify, innerObject1Verify;
        innerObject0["utf8"] = "{\"foo\":\"\\u00b7\"}";
        innerObject0["singleQuoteTest"] = "These are 'single quotes'.";
        innerObject0["doubleQuoteTest"] = "These are \"double quotes\".";
        innerObject0["wackyTest"] = "`1234567890-=~!@#$%^&*()_+[]\\{}|.;':\",./<>\\n?";
        innerObject0["badJSON"] = "{\"name\":\"bb\",\"type\":\"text\"}],\"approverTable\":false,\"ccList\":[],"
            "\"approver\":\"blah@company.com\"}";
        innerObject0["ofxTest"] = "{\"ofx\":\"<OFX>\\n<SIGNONMSGSRSV1>\\n<SONRS>\\n<STATUS><CODE>15501\\n<SEVERITY>"
            "ERROR\\n<MESSAGE>The profile currently in "
            "use.\\n<\\/"
            "STATUS>\\n<DTSERVER>20110304033419.851[0:GMT]\\n<LANGUAGE>ENG\\n<FI>\\n<ORG>BB&amp;"
            "T\\n<FID>BB&amp;T\\n<\\/FI>\\n<\\/SONRS>\\n<\\/"
            "SIGNONMSGSRSV1>\\n<SIGNUPMSGSRSV1>\\n<ACCTINFOTRNRS>\\n<TRNUID>315B1FB9-913C-991F-"
            "1BD7-6537CAA54C26\\n<STATUS>\\n<CODE>15500\\n<SEVERITY>ERROR\\n<\\/"
            "STATUS>\\n<CLTCOOKIE>4\\n<\\/ACCTINFOTRNRS>\\n<\\/SIGNUPMSGSRSV1>\\n<\\/OFX>\"}";

        // Verify we can undo our own encoding (Objects)
        innerObject0Verify = JSON::Value::parse(SComposeJSONObject(innerObject0));
        for (auto& item : innerObject0) {
            ASSERT_EQUAL(JSON::Value::parse(SToJSON(item.second)), innerObject0Verify[item.first]);
        }

        // Verify we can undo our own encoding (Arrays)
        innerObject1 = innerObject0;
        list<string> innerObjectList;
        innerObjectList.push_back(SComposeJSONObject(innerObject0));
        innerObjectList.push_back(SComposeJSONObject(innerObject1));
        auto innerObjectListVerify = JSON::Value::parse(SComposeJSONArray(innerObjectList));
        ASSERT_TRUE(innerObjectListVerify.size() == 2);

        // Verify we can undo our own encoding through 2 levels (Object)
        innerObject0Verify = innerObjectListVerify[0];
        innerObject1Verify = innerObjectListVerify.back();
        for (auto& item : innerObject0) {
            ASSERT_EQUAL(JSON::Value::parse(SToJSON(item.second)), innerObject0Verify[item.first]);
        }
        for (auto& item : innerObject1) {
            ASSERT_EQUAL(JSON::Value::parse(SToJSON(item.second)), innerObject1Verify[item.first]);
        }

        // Verify we can parse/encode PHP objects
        ASSERT_EQUAL(innerObject0["ofxTest"], SComposeJSONObject(JSON::Utils::toSTable(JSON::Value::parse(innerObject0["ofxTest"]))));

        // Preserve valid container formatting and quote invalid containers as strings.
        const string valid = "{ \"value\" : 1.00 }";
        ASSERT_EQUAL(SToJSON(valid), valid);
        ASSERT_EQUAL(JSON::Value::parse(SToJSON(valid, true)).getString(), valid);
        ASSERT_EQUAL(JSON::Value::parse(SToJSON("[1,]")).getString(), "[1,]");

        // Test NaN/Infinity handling - these should be treated as strings, not numbers
        ASSERT_EQUAL(SToJSON("nan"), "\"nan\"");
        ASSERT_EQUAL(SToJSON("inf"), "\"inf\"");
        ASSERT_EQUAL(SToJSON("-inf"), "\"-inf\"");
        ASSERT_EQUAL(SToJSON("NaN"), "\"NaN\"");
        ASSERT_EQUAL(SToJSON("Infinity"), "\"Infinity\"");
        ASSERT_EQUAL(SToJSON("-Infinity"), "\"-Infinity\"");

        // Test SComposeJSONObject with problematic values
        STable nanTest;
        nanTest["note"] = "nan";
        nanTest["value"] = "inf";
        nanTest["negative"] = "-inf";
        string nanJSON = SComposeJSONObject(nanTest);

        // Verify the JSON is valid and contains quoted strings
        ASSERT_TRUE(nanJSON.find("\"nan\"") != string::npos);
        ASSERT_TRUE(nanJSON.find("\"inf\"") != string::npos);
        ASSERT_TRUE(nanJSON.find("\"-inf\"") != string::npos);

        // Verify round-trip parsing works
        const auto nanParsed = JSON::Value::parse(nanJSON);
        ASSERT_EQUAL(nanParsed["note"].getString(), "nan");
        ASSERT_EQUAL(nanParsed["value"].getString(), "inf");
        ASSERT_EQUAL(nanParsed["negative"].getString(), "-inf");
    }

    void testEscapeUnescape()
    {
        ASSERT_EQUAL(SEscape("a,b,c", ","), "a\\,b\\,c");
        ASSERT_EQUAL(SEscape("a,b,c", ",", '\\', 3), "a\\,b");
        ASSERT_EQUAL(SUnescape(SEscape("\r\n\\\"\\zqy", "q")), "\r\n\\\"\\zqy");
        ASSERT_EQUAL(SEscape("\x1a", "\x1a"), "\\u001a");
        ASSERT_EQUAL(SUnescape("\\u0041"), "A");            // 1 Byte
        ASSERT_EQUAL(SUnescape("\\u00b7"), "\xc2\xb7");     // 2 Byte
        ASSERT_EQUAL(SUnescape("\\uc2b7"), "\xec\x8a\xb7"); // 3 Byte
        ASSERT_EQUAL(SUnescape("\\u05c0"), "\xd7\x80");     // 2 Byte, bottom 0
    }

    void testTrim()
    {
        ASSERT_EQUAL("", STrim(""));
        ASSERT_EQUAL("", STrim(" \t\n\r"));
        ASSERT_EQUAL("FooBar", STrim("FooBar"));
        ASSERT_EQUAL("FooBar", STrim(" FooBar"));
        ASSERT_EQUAL("FooBar", STrim("FooBar "));
        ASSERT_EQUAL("FooBar", STrim(" FooBar "));
    }

    void testCollapse()
    {
        ASSERT_EQUAL("", SCollapse(""));
        ASSERT_EQUAL(" ", SCollapse("   "));
        ASSERT_EQUAL(" ", SCollapse("\t  "));
        ASSERT_EQUAL("Lorem ipsum", SCollapse("Lorem ipsum"));
        ASSERT_EQUAL("Lorem ipsum", SCollapse("Lorem \r\t\nipsum"));
        ASSERT_EQUAL(" Lorem ipsum ", SCollapse("  Lorem \r\t\nipsum \r\n"));
    }

    void testStrip()
    {
        // simple SStrip
        ASSERT_EQUAL("", SStrip(""));
        ASSERT_EQUAL("   ", SStrip("   "));
        ASSERT_EQUAL("", SStrip("\t\n\r\x0b\x1f"));

        // SStrip(lhr, chars, charsAreSafe)
        ASSERT_EQUAL("FooBr", SStrip("Foo Bar", " a", false));
        ASSERT_EQUAL(" a", SStrip("Foo Bar", " a", true));
    }

    void testChunkedEncoding()
    {
        string methodLine, content, recvBuffer;
        STable headers;
        size_t processed;

        recvBuffer = "some method line\r\n"
            "header1: value1\r"
            "header2: value2\n"
            "header3: value3\r\n"
            "\r\n"
            "this is the body";
        processed = SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL((int64_t) processed, (int) recvBuffer.size());
        ASSERT_EQUAL(methodLine, "some method line");
        ASSERT_EQUAL(headers["header1"], "value1");
        ASSERT_EQUAL(headers["header2"], "value2");
        ASSERT_EQUAL(headers["header3"], "value3");
        ASSERT_EQUAL(content, "this is the body");

        recvBuffer = "some method line\r\n"
            "Content-Length: 100\r"
            "\r\n"
            "too short";
        processed = SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(processed, 0);
        ASSERT_EQUAL(methodLine, "");
        ASSERT_EQUAL(content, "");

        recvBuffer = "some method line\r\n"
            "Content-Length: 5\r"
            "\r\n"
            "too short";          // only 'too s' read.
        SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(methodLine, "some method line");
        ASSERT_EQUAL(content, "too s");

        recvBuffer = "some method line\r\n"
            "Transfer-Encoding: chunked\r"
            "\r\n"
            "5\r\n"
            "abcde\r\n"
            "a; ignored chunk header crap\r\n"
            "0123456789\r\n"
            "0\r\n"
            "\r\n";
        SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(methodLine, "some method line");
        ASSERT_EQUAL(content, "abcde0123456789");

        recvBuffer = "some method line\r\n"
            "Transfer-Encoding: chunked\r"
            "\r\n"
            "6\r\n"          // one too long.
            "abcde";
        SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(methodLine, "");
        ASSERT_EQUAL(content, "");

        recvBuffer = "some method line\r\n"
            "Transfer-Encoding: chunked\r"
            "\r\n"
            "5\r\n"          // exact without end.
            "abcde";
        SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(methodLine, "");
        ASSERT_EQUAL(content, "");

        recvBuffer = "some method line\r\n"
            "header1: value1\r"
            "header2: value2\n"
            "Transfer-Encoding: chunked\r"
            "\r\n"
            "5\r\n"
            "abcde\r\n"
            "a; ignored chunk header crap\r\n"
            "0123456789\r\n"
            "0\r\n"
            "header2: value2a\n"
            "header3: value3\n"
            "\r\n";
        SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(methodLine, "some method line");
        ASSERT_EQUAL(headers["header1"], "value1");
        ASSERT_EQUAL(headers["header2"], "value2a");
        ASSERT_EQUAL(headers["header3"], "value3");
        ASSERT_EQUAL(content, "abcde0123456789");

        recvBuffer = "some method line x\r\n"
            "Transfer-Encoding: chunked\r"
            "\r\n"
            "5\r\n"
            "abcde\r\n"
            "aa; ignored chunk header crap\r\n"          // too long
            "0123456789\r\n"
            "0\r\n"
            "\r\n";
        SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(methodLine, "");
        ASSERT_EQUAL(content, "");

        recvBuffer = "some method line y\r\n"
            "Transfer-Encoding: chunked\r"
            "\r\n"
            "5\r\n"
            "abcde\r\n"
            "az; ignored chunk header crap\r\n"          // invalid hex
            "0123456789\r\n"
            "0\r\n"
            "\r\n";
        SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(methodLine, "some method line y");
        ASSERT_EQUAL(content, "abcde"); // partial fail.

        recvBuffer = "some method line z\r\n"
            "Transfer-Encoding: chunked\r"
            "\r\n"
            "5\r\n"
            "abcde\r\n"
            "a; ignored chunk header crap\r\n"
            "0123456789\r\n"
            "0\r\n";
        // "\r\n"; // missing last new line.
        SParseHTTP(recvBuffer.c_str(), recvBuffer.length(), methodLine, headers, content);
        ASSERT_EQUAL(methodLine, "");
        ASSERT_EQUAL(content, "");
    }

    void testDaysInMonth()
    {
        ASSERT_EQUAL(SDaysInMonth(2012, 2), 29);
        ASSERT_EQUAL(SDaysInMonth(2013, 2), 28);
        ASSERT_EQUAL(SDaysInMonth(2013, 4), 30);
        ASSERT_EQUAL(SDaysInMonth(2014, 1), 31);
        ASSERT_EQUAL(SDaysInMonth(2014, 7), 31);
    }

    void testIncrementalChunkedResponse()
    {
        // Given a chunked HTTP response with a complete first chunk.
        SHTTPResponseParser parser;
        SData response;
        using Result = SHTTPResponseParser::Result;
        const string prefix = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5;extension=value\r\nhello\r\n";
        string received;

        // When a complete chunk arrives one byte at a time before the response terminates.
        for (const char character : prefix) {
            received += character;
            const auto result = parser.parse(received, response, false, false);

            // Then the response stays pending after each byte.
            ASSERT_TRUE(result == Result::NEED_MORE);
        }

        // Then its body is available before the rest of the response.
        ASSERT_EQUAL(response.content, "hello");

        // When later chunks and trailers finish the same response and the buffer contains another message.
        received += "6\r\n world\r\n0\r\nX-Result: done\r\n\r\n";
        const size_t messageSize = received.size();
        received += "HTTP/1.1 204 No Content\r\n\r\n";
        const auto result = parser.parse(received, response, false, false);

        // Then the parser consumes only the first message and preserves its accumulated body and trailers.
        ASSERT_TRUE(result == Result::COMPLETE);
        ASSERT_EQUAL(parser.consumed(), messageSize);
        ASSERT_EQUAL(response.content, "hello world");
        ASSERT_EQUAL(response["Content-Length"], "11");
        ASSERT_EQUAL(response["X-Result"], "done");
        ASSERT_FALSE(response.isSet("Transfer-Encoding"));
    }

    void testHTTPResponseBodyFraming()
    {
        // Given a response with a declared length and a separate close-delimited response.
        SHTTPResponseParser sized;
        SHTTPResponseParser closeDelimited;
        SData sizedResponse;
        SData closeDelimitedResponse;
        using Result = SHTTPResponseParser::Result;
        const string sizedPrefix = "200 OK\r\nContent-Length: 5\r\n\r\nhe";
        const string closePrefix = "HTTP/1.1 200 OK\r\n\r\nhe";

        // When the first part of each body arrives.
        const auto sizedPartial = sized.parse(sizedPrefix, sizedResponse, false, false);
        const auto closePartial = closeDelimited.parse(closePrefix, closeDelimitedResponse, false, false);

        // Then both responses expose the partial body and remain pending.
        ASSERT_TRUE(sizedPartial == Result::NEED_MORE);
        ASSERT_TRUE(closePartial == Result::NEED_MORE);
        ASSERT_EQUAL(sizedResponse.content, "he");
        ASSERT_EQUAL(closeDelimitedResponse.content, "he");

        // When the remaining bytes arrive while both connections are still open.
        const auto sizedComplete = sized.parse(sizedPrefix + "llo", sizedResponse, false, false);
        const auto closePending = closeDelimited.parse(closePrefix + "llo", closeDelimitedResponse, false, false);

        // Then only the response with a declared length completes, preserving its body and status line.
        ASSERT_TRUE(sizedComplete == Result::COMPLETE);
        ASSERT_TRUE(closePending == Result::NEED_MORE);
        ASSERT_EQUAL(sizedResponse.content, "hello");
        ASSERT_EQUAL(sizedResponse.methodLine, "200 OK");

        // When the second connection closes.
        const auto closeComplete = closeDelimited.parse(closePrefix + "llo", closeDelimitedResponse, true, false);

        // Then the second response completes without duplicating body bytes.
        ASSERT_TRUE(closeComplete == Result::COMPLETE);
        ASSERT_EQUAL(closeDelimitedResponse.content, "hello");
    }

    void testHTTPResponseWithoutBody()
    {
        // Given an informational response followed by a final response with a representation length but no body.
        const string interim = "HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n\r\n";
        const string final = "HTTP/1.1 304 Not Modified\r\nContent-Length: 12\r\n\r\n";
        SHTTPResponseParser parser;
        SData response;
        using Result = SHTTPResponseParser::Result;

        // When the informational response arrives.
        const auto pending = parser.parse(interim, response, false, false);

        // Then the parser waits for the final response.
        ASSERT_TRUE(pending == Result::NEED_MORE);

        // When the final response arrives on the same connection.
        const auto result = parser.parse(interim + final, response, false, false);

        // Then the final headers complete the response and preserve the representation length.
        ASSERT_TRUE(result == Result::COMPLETE);
        ASSERT_EQUAL(parser.consumed(), interim.size() + final.size());
        ASSERT_EQUAL(response.methodLine, "HTTP/1.1 304 Not Modified");
        ASSERT_EQUAL(response["Content-Length"], "12");
        ASSERT_FALSE(response.isSet("Link"));
        ASSERT_TRUE(response.content.empty());
    }

    void testInternalResponseBody()
    {
        // Given an internal Auth response whose status code permits a body.
        const string body = R"({"ownerAmountOwed":"100"})";
        const string header = "304 Owner needs to pay up.\r\nContent-Length: " + to_string(body.size()) + "\r\n\r\n";
        SHTTPResponseParser parser;
        SData response;
        using Result = SHTTPResponseParser::Result;

        // When the headers arrive before the body.
        const auto pending = parser.parse(header, response, false, false);

        // Then the parser waits for the declared body.
        ASSERT_TRUE(pending == Result::NEED_MORE);

        // When the body arrives on the same connection.
        const auto result = parser.parse(header + body, response, false, false);

        // Then the response completes with its status line and full body.
        ASSERT_TRUE(result == Result::COMPLETE);
        ASSERT_EQUAL(response.methodLine, "304 Owner needs to pay up.");
        ASSERT_EQUAL(response.content, body);
        ASSERT_EQUAL(parser.consumed(), header.size() + body.size());
    }

    void testGZip()
    {
        // All these really test is that we won't segfault or anything.
        string data = "";
        ASSERT_TRUE(SGZip(data).length() > 1);

        data += (char) (SRandom::rand64() % 256);
        ASSERT_TRUE(SGZip(data).length() > 1);

        data = "";
        for (int i = 0; i < 10000000; i++) {
            data += (char) (SRandom::rand64() % 256);
        }
        ASSERT_TRUE(SGZip(data).length() > 1);

        // Ok, this actually tests for correctness.
        data = "this is a test";
        ASSERT_EQUAL(SToHex(SGZip(data)), "1F8B08000000000002032BC9C82C5600A2448592D4E21200EAE71E0D0E000000");

        // Test end to end.
        ASSERT_EQUAL(SGUnzip(SGZip(data)), data);
    }

    void testConstantTimeEquals()
    {
        // Tests equality but not timing, which is really the important part of this function.
        ASSERT_TRUE(SConstantTimeEquals("", ""));
        ASSERT_TRUE(SConstantTimeEquals("a", "a"));
        ASSERT_TRUE(!SConstantTimeEquals("A", "a"));
        ASSERT_TRUE(SConstantTimeIEquals("A", "a"));
        ASSERT_TRUE(SConstantTimeEquals("1F8B08000000000002032BC9C82C5600A2448592D4E21200EAE71E0D0E000000",
                                        "1F8B08000000000002032BC9C82C5600A2448592D4E21200EAE71E0D0E000000"));
        ASSERT_TRUE(!SConstantTimeEquals("", "secret"));
        ASSERT_TRUE(!SConstantTimeEquals("secret", ""));
        ASSERT_TRUE(!SConstantTimeEquals("secre", "secret"));
        ASSERT_TRUE(!SConstantTimeEquals("secret", "secre"));
        ASSERT_TRUE(!SConstantTimeEquals("1F8B08000000000002032BC9C82C5600A2448592D4E21200EAE71E0D0E000000", "a"));
    }

    void testParseIntegerList()
    {
        list<int64_t> before;
        for (int i = -10; i < 300; i++) {
            before.push_back(i);
        }
        list<int64_t> after = SParseIntegerList(SComposeList(before));
        ASSERT_TRUE(before == after);
    }

    void testSParseList()
    {
        const char buffer[] = {'x', 'a', ',', ' ', 'b', ',', 'c', 'y'};
        const string_view view(buffer + 1, 6);
        list<string> values = {"stale"};
        ASSERT_TRUE(SParseList(view, values));
        ASSERT_EQUAL(values, (list<string>{"a", "b", "c"}));
        ASSERT_EQUAL(SParseList(view), values);
        ASSERT_EQUAL(SParseList("a, b,c"), values);
        ASSERT_EQUAL(SParseList("a, b,c"s), values);
        ASSERT_EQUAL(SParseList("a; b;c"sv, ';'), values);
        ASSERT_TRUE(SParseList("a; b;c", values, ';'));
        ASSERT_EQUAL(values, (list<string>{"a", "b", "c"}));

        ASSERT_EQUAL(SParseList("  a  , ,b,, \tc"sv), (list<string>{"a  ", "b", "\tc"}));
        ASSERT_FALSE(SParseList("a,"sv, values));
        ASSERT_EQUAL(values, list<string>{"a"});
        ASSERT_FALSE(SParseList(string_view{}, values));
        ASSERT_TRUE(values.empty());
        ASSERT_TRUE(SParseList(string_view{}).empty());
        ASSERT_TRUE(SParseList(" , , "sv).empty());

        ASSERT_EQUAL(SParseList("a,b\0,c"sv), (list<string>{"a", "b"}));
        ASSERT_EQUAL(SParseList("a,b\0,c"s), (list<string>{"a", "b"}));
        ASSERT_FALSE(SParseList("\0ignored"sv, values));
        ASSERT_TRUE(values.empty());

        string source = "one,two";
        ASSERT_TRUE(SParseList(string_view(source), values));
        source.assign(source.size(), 'x');
        ASSERT_EQUAL(values, (list<string>{"one", "two"}));
    }

    void testSData()
    {
        SData a("this is a methodline");
        SData b("methodline");
        ASSERT_EQUAL(a.methodLine, "this is a methodline");
        ASSERT_EQUAL(b.methodLine, "methodline");
        ASSERT_EQUAL(a.getVerb(), "this");
        ASSERT_EQUAL(b.getVerb(), "methodline");

        SData c("Test");
        c.set("a", 1);
        c.set("b", 2.5);
        c.set("c", 3ll);
        c.set("d", 4ull);
        c.set("e", "char*");
        c.set("f", string("string"));
        c.set("g", 'a'); // char, get's converted to number, not string!
        c.set("h", true);
        c.set("i", false);

        ASSERT_EQUAL(c["a"], "1");
        ASSERT_EQUAL(SToFloat(c["b"]), 2.5);
        ASSERT_EQUAL(c["c"], "3");
        ASSERT_EQUAL(c["d"], "4");
        ASSERT_EQUAL(c["e"], "char*");
        ASSERT_EQUAL(c["f"], "string");
        ASSERT_EQUAL(SToInt(c["g"]), 97);
        ASSERT_EQUAL(c["h"], "true");
        ASSERT_EQUAL(c["i"], "false");
    }

    void testSTable()
    {
        // Verify that auto-stringification works.
        STable test;
        test["a"] = 1;
        test["b"] = -1;
        test["c"] = 0;
        test["d"] = 5000000001;
        test["e"] = -5000000001;
        test["f"] = 1.2;
        test["g"] = (unsigned char) 'a';
        test["h"] = 'b';
        test["i"] = "string";
        test["j"] = true;
        test["k"] = false;
        ASSERT_EQUAL(test["a"], "1");
        ASSERT_EQUAL(test["b"], "-1");
        ASSERT_EQUAL(test["c"], "0");
        ASSERT_EQUAL(test["d"], "5000000001");
        ASSERT_EQUAL(test["e"], "-5000000001");
        ASSERT_EQUAL(test["f"], "1.200000"); // default precision.
        ASSERT_EQUAL(test["g"], "a");
        ASSERT_EQUAL(test["h"], "b");
        ASSERT_EQUAL(test["i"], "string");
        ASSERT_EQUAL(test["j"], "true");
        ASSERT_EQUAL(test["k"], "false");
    }

    void testFileIO()
    {
        const string path = "./fileio.test";
        const string contents = "test";
        string readBuffer;

        // File doesn't exist yet
        ASSERT_TRUE(!SFileExists(path));

        // We can create a file
        ASSERT_TRUE(SFileSave(path, contents));

        // The file exists
        ASSERT_TRUE(SFileExists(path));

        // We can read its contents
        ASSERT_TRUE(SFileLoad(path, readBuffer));

        // The contents did not change
        ASSERT_EQUAL(readBuffer, contents);

        // The file length is correct
        ASSERT_EQUAL(SFileSize(path), contents.length());

        // We can delete the file
        ASSERT_TRUE(SFileDelete(path));

        // The file no longer exists
        ASSERT_TRUE(!SFileExists(path));

        // The non-existent file's size is reported as zero
        ASSERT_EQUAL(SFileSize(path), 0);
    }

    void testSQ()
    {
        const string value = "prefixO'Malleysuffix";
        const string_view substring(value.data() + 6, 8);
        ASSERT_EQUAL(SQ(substring), "'O''Malley'");
        ASSERT_EQUAL(SQ(string_view(value.data() + 6, 0)), "''");
    }

    void testSQList()
    {
        list<int> intList;
        list<unsigned> uintList;
        list<int64_t> int64List;
        list<uint64_t> uint64List;
        list<string> stringList;

        vector<int> intVector;
        vector<unsigned> uintVector;
        vector<int64_t> int64Vector;
        vector<uint64_t> uint64Vector;
        vector<string> stringVector;

        set<int> intSet;
        set<unsigned> uintSet;
        set<int64_t> int64Set;
        set<uint64_t> uint64Set;
        set<string> stringSet;
        const string stringViewValues = "firstsecond";
        vector<string_view> stringViewVector = {
            string_view(stringViewValues.data(), 5),
            string_view(stringViewValues.data() + 5, 6),
        };

        ASSERT_EQUAL(SQList(intList), "");
        ASSERT_EQUAL(SQList(uintList), "");
        ASSERT_EQUAL(SQList(int64List), "");
        ASSERT_EQUAL(SQList(uint64List), "");
        ASSERT_EQUAL(SQList(stringList), "");

        ASSERT_EQUAL(SQList(intVector), "");
        ASSERT_EQUAL(SQList(uintVector), "");
        ASSERT_EQUAL(SQList(int64Vector), "");
        ASSERT_EQUAL(SQList(uint64Vector), "");
        ASSERT_EQUAL(SQList(stringVector), "");

        ASSERT_EQUAL(SQList(intSet), "");
        ASSERT_EQUAL(SQList(uintSet), "");
        ASSERT_EQUAL(SQList(int64Set), "");
        ASSERT_EQUAL(SQList(uint64Set), "");
        ASSERT_EQUAL(SQList(stringSet), "");

        intList.push_back(1);
        uintList.push_back(1);
        int64List.push_back(-10000000000);
        uint64List.push_back(10000000000);
        stringList.push_back("1");

        intVector.push_back(1);
        uintVector.push_back(1);
        int64Vector.push_back(-10000000000);
        uint64Vector.push_back(10000000000);
        stringVector.push_back("1");

        intSet.insert(1);
        uintSet.insert(1);
        int64Set.insert(-10000000000);
        uint64Set.insert(10000000000);
        stringSet.insert("1");

        ASSERT_EQUAL(SQList(intList), "1");
        ASSERT_EQUAL(SQList(uintList), "1");
        ASSERT_EQUAL(SQList(int64List), "-10000000000");
        ASSERT_EQUAL(SQList(uint64List), "10000000000");
        ASSERT_EQUAL(SQList(stringList), "'1'");

        ASSERT_EQUAL(SQList(intVector), "1");
        ASSERT_EQUAL(SQList(uintVector), "1");
        ASSERT_EQUAL(SQList(int64Vector), "-10000000000");
        ASSERT_EQUAL(SQList(uint64Vector), "10000000000");
        ASSERT_EQUAL(SQList(stringVector), "'1'");

        ASSERT_EQUAL(SQList(intSet), "1");
        ASSERT_EQUAL(SQList(uintSet), "1");
        ASSERT_EQUAL(SQList(int64Set), "-10000000000");
        ASSERT_EQUAL(SQList(uint64Set), "10000000000");
        ASSERT_EQUAL(SQList(stringSet), "'1'");

        intList.push_back(-1);
        uintList.push_back(2);
        int64List.push_back(10000000000);
        uint64List.push_back(2);
        stringList.push_back("potato");

        intVector.push_back(-1);
        uintVector.push_back(2);
        int64Vector.push_back(10000000000);
        uint64Vector.push_back(2);
        stringVector.push_back("potato");

        intSet.insert(-1);
        uintSet.insert(2);
        int64Set.insert(10000000000);
        uint64Set.insert(2);
        stringSet.insert("potato");

        ASSERT_EQUAL(SQList(intList), "1, -1");
        ASSERT_EQUAL(SQList(uintList), "1, 2");
        ASSERT_EQUAL(SQList(int64List), "-10000000000, 10000000000");
        ASSERT_EQUAL(SQList(uint64List), "10000000000, 2");
        ASSERT_EQUAL(SQList(stringList), "'1', 'potato'");

        ASSERT_EQUAL(SQList(intSet), "-1, 1");
        ASSERT_EQUAL(SQList(uintSet), "1, 2");
        ASSERT_EQUAL(SQList(int64Set), "-10000000000, 10000000000");
        ASSERT_EQUAL(SQList(uint64Set), "2, 10000000000");
        ASSERT_EQUAL(SQList(stringSet), "'1', 'potato'");

        ASSERT_EQUAL(SQList(intVector), "1, -1");
        ASSERT_EQUAL(SQList(uintVector), "1, 2");
        ASSERT_EQUAL(SQList(int64Vector), "-10000000000, 10000000000");
        ASSERT_EQUAL(SQList(uint64Vector), "10000000000, 2");
        ASSERT_EQUAL(SQList(stringVector), "'1', 'potato'");
        ASSERT_EQUAL(SQList(stringViewVector), "'first', 'second'");

        ASSERT_EQUAL(SQList(intVector), SQList(SComposeList(intList)));
        ASSERT_EQUAL(SQList(stringList), SQList(SComposeList(stringList), false));
    }

    void testUpperLower()
    {
        ASSERT_EQUAL(SToUpper("asdf"), "ASDF");
        ASSERT_EQUAL(SToUpper("as-as"), "AS-AS");
        ASSERT_EQUAL(SToLower("ASDF"), "asdf");
        ASSERT_EQUAL(SToLower("AS_DF"), "as_df");
    }

    void testRandom()
    {
        // There's not really a good way to test a random number generator. This test is here in case someone wants to
        // uncomment the `cout` line and verify that the numbers don't all come out the same, or sequential, but an
        // automated test for this is impractical. This might be useful if you change the random number code and want
        // to make sure it's not fundamentally broken.
        for (int i = 0; i < 50; i++) {
            uint64_t randomNumber = SRandom::rand64();
            ASSERT_TRUE(randomNumber | 1); // Shuts up the "unused variable" warning.
            // cout << "Randomly generated uint64_t: " << randomNumber << endl;
        }
    }

    void testHexConversion()
    {
        ASSERT_EQUAL(SStrFromHex("48656c6c6f"), "Hello");
        ASSERT_EQUAL(SStrFromHex("48656C6C6f"), "Hello");

        string start = "I wish I was an Oscar Meyer Weiner";
        ASSERT_EQUAL(SStrFromHex(SToHex(start)), start);
    }

    void testBase32Conversion()
    {
        ASSERT_EQUAL(SBase32HexStringFromBase32("ABCDEF"), "012345");
        ASSERT_EQUAL(SBase32HexStringFromBase32("LMNOPQRST"), "BCDEFGHIJ");

        ASSERT_EQUAL(SHexStringFromBase32("RQMRTRON"), "DEADBEEF17")
    }

    void testContains()
    {
        list<string> stringList = list<string>();
        stringList.push_back("asdf");
        ASSERT_TRUE(SContains(stringList, "asdf"));
        ASSERT_FALSE(SContains(stringList, "fdsa"));

        const char listBuffer[] = {'x', 'a', 's', 'd', 'f', 'y'};
        const string_view listView(listBuffer + 1, 4);
        ASSERT_TRUE(SContains(stringList, listView));
        ASSERT_FALSE(SContains(stringList, listView.substr(0, 3)));
        ASSERT_FALSE(SContains(list<string>{}, listView));
        ASSERT_TRUE(SContains(list<string>{""}, string_view{}));
        ASSERT_TRUE(SContains(list<string>{"a\0b"s}, "a\0b"sv));
        ASSERT_FALSE(SContains(list<string>{"a\0b"s}, "a"sv));

        const list<string_view> views = {listView, "other"};
        ASSERT_TRUE(SContains(views, "asdf"s));
        ASSERT_TRUE(SContains(views, "other"));
        ASSERT_FALSE(SContains(views, "missing"s));
        const list<int> numbers = {1, 2};
        ASSERT_TRUE(SContains(numbers, 1));
        ASSERT_TRUE(SContains(numbers, 2LL));
        ASSERT_FALSE(SContains(numbers, 3LL));

        ASSERT_TRUE(SContains(string("asdf"), "a"));
        ASSERT_TRUE(SContains(string("asdf"), string("asd")));

        const char buffer[] = {'x', 'a', 'b', 'c', 'y'};
        const string_view view(buffer + 1, 3);
        ASSERT_TRUE(SContains(view, "bc"));
        ASSERT_TRUE(SContains("xabc"s, view));
        ASSERT_TRUE(SContains("abc", view));
        ASSERT_TRUE(SContains(view, "bc"s));
        ASSERT_TRUE(SContains(view, view.substr(1)));
        ASSERT_FALSE(SContains(view, "cy"));
        ASSERT_FALSE(SContains(view, "abcd"));
        ASSERT_FALSE(SContains(view, "BC"));
        ASSERT_TRUE(SContains(view, string_view{}));
        ASSERT_TRUE(SContains(string_view{}, string_view{}));
        ASSERT_FALSE(SContains(string_view{}, view));
        ASSERT_TRUE(SContains("a\0bc"sv, "\0b"sv));
        ASSERT_TRUE(SContains(view, 'c'));
        ASSERT_FALSE(SContains(view, 'y'));
        ASSERT_FALSE(SContains(string_view{}, 'a'));
        ASSERT_TRUE(SContains("a\0b"sv, '\0'));

        ASSERT_TRUE(SContains("abc", "bc"));
        ASSERT_TRUE(SContains("abc", 'b'));
        ASSERT_TRUE(SContains(SString("abc"), "bc"));
    }

    void testStringViewConcatenation()
    {
        const char buffer[] = {'a', 'b', 'c', 'd'};
        const string_view view(buffer + 1, 2);
        const string text = "text";
        const SString tableValue = "table";
        ASSERT_EQUAL(view + text, "bctext");
        ASSERT_EQUAL(text + view, "textbc");
        ASSERT_EQUAL(view + "literal", "bcliteral");
        ASSERT_EQUAL("literal" + view, "literalbc");
        ASSERT_EQUAL(view + view, "bcbc");
        ASSERT_EQUAL(view + tableValue, "bctable");
        ASSERT_EQUAL(tableValue + view, "tablebc");
        ASSERT_EQUAL("prefix" + view + text + "suffix", "prefixbctextsuffix");
        ASSERT_EQUAL(text, "text");
        ASSERT_EQUAL(tableValue, "table");

        ASSERT_EQUAL(string_view{} + view, "bc");
        ASSERT_EQUAL(view + string_view{}, "bc");
        ASSERT_EQUAL(string_view{} + string_view{}, "");
        ASSERT_EQUAL("a\0b"sv + "c\0d"sv, "a\0bc\0d"s);

        // A view may refer to the string whose storage is reused, even when concatenation reallocates.
        string appendTarget(100, 'a');
        const string_view appendView(appendTarget.data(), appendTarget.size());
        ASSERT_EQUAL(move(appendTarget) + appendView, string(200, 'a'));
        string prependTarget(100, 'b');
        const string_view prependView(prependTarget.data(), prependTarget.size());
        ASSERT_EQUAL(prependView + move(prependTarget), string(200, 'b'));

        ASSERT_EQUAL(text + "literal", "textliteral");
        ASSERT_EQUAL("literal" + text, "literaltext");
        ASSERT_EQUAL(text + text, "texttext");
    }

    void testSIEquals()
    {
        const char buffer[] = {'x', 'H', 'e', 'L', 'L', 'o', 'y'};
        const string_view view(buffer + 1, 5);
        ASSERT_TRUE(SIEquals(view, "hello"));
        ASSERT_TRUE(SIEquals("HELLO"s, view));
        ASSERT_TRUE(SIEquals(view, "hello"sv));
        ASSERT_TRUE(SIEquals("Hello", "hELLo"));
        ASSERT_FALSE(SIEquals(view, "hell"));
        ASSERT_FALSE(SIEquals("hell", view));
        ASSERT_FALSE(SIEquals(view, "helloy"));
        ASSERT_FALSE(SIEquals(view, "world"));
        ASSERT_TRUE(SIEquals(string_view{}, ""));
        ASSERT_TRUE(SIEquals(string_view{}, string_view{}));
        ASSERT_FALSE(SIEquals(string_view{}, view));
        ASSERT_FALSE(SIEquals(view, string_view{}));

        // Preserve the previous strcasecmp behavior for strings containing NULs.
        ASSERT_TRUE(SIEquals("a\0suffix"sv, "A"));
        ASSERT_TRUE(SIEquals("A"s, "a\0suffix"s));
        ASSERT_TRUE(SIEquals("a\0left"sv, "A\0right"sv));
        ASSERT_TRUE(SIEquals(string_view{}, "\0suffix"sv));
        ASSERT_FALSE(SIEquals("a\0suffix"sv, "b\0suffix"sv));
    }

    void testSStartsWith()
    {
        const char buffer[] = {'x', 'a', 'b', 'c', 'y'};
        const string_view view(buffer + 1, 3);
        ASSERT_TRUE(SStartsWith(view, "ab"));
        ASSERT_TRUE(SStartsWith(view, "abc"s));
        ASSERT_TRUE(SStartsWith("abcd"s, view));
        ASSERT_TRUE(SStartsWith(view, view.substr(0, 2)));
        ASSERT_TRUE(SStartsWith("abc", "ab"));
        ASSERT_FALSE(SStartsWith(view, "bc"));
        ASSERT_FALSE(SStartsWith(view, "abcd"));
        ASSERT_FALSE(SStartsWith(view, "AB"));
        ASSERT_TRUE(SStartsWith(view, string_view{}));
        ASSERT_TRUE(SStartsWith(string_view{}, string_view{}));
        ASSERT_FALSE(SStartsWith(string_view{}, view));
        ASSERT_TRUE(SStartsWith(buffer + 1, 3, buffer + 1, 2));

        ASSERT_TRUE(SStartsWith("a\0left"sv, "a\0right"sv.substr(0, 3)));
        ASSERT_FALSE(SStartsWith("a\0"sv, "a\0b"sv));
    }

    void testFirstOfMonth()
    {
        string timeStamp = "2020-03-01";
        string timeStamp2 = "2020-12-01";
        string timeStamp3 = "2020-06-17";
        string timeStamp4 = "2020-07-07";
        string timeStamp5 = "2020-11-11";
        string octalTimestamp = "2019-09-03";
        string notATimeStamp = "this is not a timestamp";

        ASSERT_EQUAL(SFirstOfMonth(timeStamp, 1), "2020-04-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp2, 1), "2021-01-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp3, 1), "2020-07-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4), "2020-07-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, 12), "2021-07-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, 25), "2022-08-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, -1), "2020-06-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, -13), "2019-06-01")
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, -25), "2018-06-01")
        ASSERT_EQUAL(SFirstOfMonth(timeStamp5, 3), "2021-02-01");
        ASSERT_EQUAL(SFirstOfMonth(octalTimestamp, 1), "2019-10-01");
        ASSERT_THROW(SFirstOfMonth(notATimeStamp), SException);

        ASSERT_EQUAL(SFirstOfMonth(timeStamp4), "2020-07-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, 1), "2020-08-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, 6), "2021-01-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, 13), "2021-08-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, 25), "2022-08-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, -1), "2020-06-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, -7), "2019-12-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, -13), "2019-06-01");
        ASSERT_EQUAL(SFirstOfMonth(timeStamp4, -25), "2018-06-01");
    }

    void SREMatchTest()
    {
        // Basic case.
        ASSERT_TRUE(SREMatch(".*cat.*", "this contains cat"));
        ASSERT_FALSE(SREMatch(".*cat.*", "this does not"));

        // Case sensitive but case doesn't match.
        ASSERT_FALSE(SREMatch(".*CAT.*", "this contains cat"));

        // Case-insensitive.
        ASSERT_TRUE(SREMatch(".*CAT.*", "this contains cat", false));
        ASSERT_FALSE(SREMatch(".*CAT.*", "this does not", false));

        // Capture groups don't break internal code.
        ASSERT_TRUE(SREMatch(".*cat.*", "(this) (contains) (cat)"));
        ASSERT_FALSE(SREMatch(".*cat.*", "(this) (does) (not)"));

        // Partial matches aren't counted.
        ASSERT_FALSE(SREMatch("cat", "this contains cat"));

        // Now try with partial specified, should work.
        ASSERT_TRUE(SREMatch("cat", "this contains cat", true, true));

        // Test returning matches.
        vector<string> matches;
        SREMatch(R"((\w+) (\w+) (\w+))", "this contains cat", false, false, &matches);

        // The whole string, and the three groups.
        ASSERT_EQUAL(matches.size(), 4);
        ASSERT_EQUAL(matches[0], "this contains cat");
        ASSERT_EQUAL(matches[1], "this");
        ASSERT_EQUAL(matches[2], "contains");
        ASSERT_EQUAL(matches[3], "cat");

        // Let's do multiple matches.
        string catNames = "kitty Whiskers, kitty Mittens, kitty Snowball";
        auto matchList = SREMatchAll(R"(kitty\s+(\w+))", catNames);
        ASSERT_EQUAL(matchList.size(), 3);
        ASSERT_EQUAL(matchList[0][1], "Whiskers");
        ASSERT_EQUAL(matchList[1][1], "Mittens");
        ASSERT_EQUAL(matchList[2][1], "Snowball");

        SRECompiledRegex compiledRegex = SRECompile(R"(KITTY\s+(\w+))", false);
        ASSERT_FALSE(SREMatch(compiledRegex, catNames));
        ASSERT_TRUE(SREMatch(compiledRegex, catNames, true));
        ASSERT_EQUAL(SREMatchAll(compiledRegex, catNames).size(), 3);
    }

    void SREReplaceTest()
    {
        // This specifically tests multiple replacements and that the final string is longer than the starting string.
        string from = "a cat is not a dog it is a cat";
        string expected = "a dinosaur is not a dog it is a dinosaur";
        string result = SREReplace("cat", from, "dinosaur");
        ASSERT_EQUAL(result, expected);

        // And test case sensitivity (disabled)
        string result2 = SREReplace("CAT", from, "dinosaur");
        ASSERT_EQUAL(result2, from);

        // And test case sensitivity (enabled)
        string result3 = SREReplace("CAT", from, "dinosaur", false);
        ASSERT_EQUAL(result3, expected);

        // Test match groups.
        string from2 = "a cat did something to a dog";
        string result4 = SREReplace("cat(.*)dog", from2, "chicken$1horse");
        ASSERT_EQUAL(result4, "a chicken did something to a horse");

        SRECompiledRegex compiledRegex = SRECompile("CAT", false);
        ASSERT_EQUAL(SREReplace(compiledRegex, from, "dinosaur"), expected);
        ASSERT_EQUAL(SREReplace(compiledRegex, "another cat", "dinosaur"), "another dinosaur");
    }

    void testSReplace()
    {
        // Test empty find string (should return original)
        ASSERT_EQUAL(SReplace("hello", "", "x"), "hello");

        // Test no matches found (should return original)
        ASSERT_EQUAL(SReplace("hello world", "xyz", "abc"), "hello world");

        // Test single match
        ASSERT_EQUAL(SReplace("hello world", "world", "universe"), "hello universe");

        // Test multiple matches
        ASSERT_EQUAL(SReplace("cat cat cat", "cat", "dog"), "dog dog dog");

        // Test replacing with longer string
        ASSERT_EQUAL(SReplace("a b c", " ", " SPACE "), "a SPACE b SPACE c");

        // Test replacing with shorter string
        ASSERT_EQUAL(SReplace("LONGWORD test LONGWORD", "LONGWORD", "x"), "x test x");

        // Test replacing with empty string
        ASSERT_EQUAL(SReplace("remove this remove", "remove ", ""), "this remove");

        // Test consecutive matches
        ASSERT_EQUAL(SReplace("aaaa", "aa", "b"), "bb");

        // Test overlapping patterns (non-overlapping replacement)
        ASSERT_EQUAL(SReplace("ababab", "ab", "X"), "XXX");

        // Test with special characters
        ASSERT_EQUAL(SReplace("a.b.c", ".", "_"), "a_b_c");

        // Test at beginning and end
        ASSERT_EQUAL(SReplace("test middle test", "test", "X"), "X middle X");

        // Test real-world use case from SQLite.cpp (removing spaces)
        string sql1 = "CREATE INDEX idx ON table ( col )";
        string sql2 = "CREATE  INDEX  idx  ON  table  (  col  )";
        ASSERT_EQUAL(SReplace(sql1, " ", ""), SReplace(sql2, " ", ""));

        // Test empty input
        ASSERT_EQUAL(SReplace("", "x", "y"), "");

        // Test single character replacements
        ASSERT_EQUAL(SReplace("x", "x", "y"), "y");

        // Test long strings
        string longInput(1000, 'a');
        string longOutput = SReplace(longInput, "a", "bb");
        ASSERT_EQUAL(longOutput.size(), 2000);
        ASSERT_EQUAL(longOutput, string(2000, 'b'));
    }

    void testSReplaceAll()
    {
        // Test empty unsafe chars (should return original)
        ASSERT_EQUAL(SReplaceAll("hello", "", '_'), "hello");

        // Test no unsafe chars found (should return original)
        ASSERT_EQUAL(SReplaceAll("hello", "xyz", '_'), "hello");

        // Test single unsafe char
        ASSERT_EQUAL(SReplaceAll("hello world", " ", '_'), "hello_world");

        // Test multiple unsafe chars
        ASSERT_EQUAL(SReplaceAll("a!b@c#d", "!@#", '_'), "a_b_c_d");

        // Test all chars are unsafe
        ASSERT_EQUAL(SReplaceAll("abc", "abc", 'X'), "XXX");

        // Test consecutive unsafe chars
        ASSERT_EQUAL(SReplaceAll("a!!!b", "!", '_'), "a___b");

        // Test with special characters
        ASSERT_EQUAL(SReplaceAll("path/to/file.txt", "/.", '_'), "path_to_file_txt");

        // Test URL-like string
        ASSERT_EQUAL(SReplaceAll("http://example.com/path?query=value", ":/?=", '_'),
                     "http___example.com_path_query_value");

        // Test empty input
        ASSERT_EQUAL(SReplaceAll("", "xyz", '_'), "");

        // Test single character input
        ASSERT_EQUAL(SReplaceAll("a", "a", 'X'), "X");
        ASSERT_EQUAL(SReplaceAll("a", "b", 'X'), "a");

        // Test all ASCII special characters
        string specialChars = "!@#$%^&*()_+-=[]{}|;:',.<>?/";
        string result = SReplaceAll("test string", specialChars, '_');
        ASSERT_EQUAL(result, "test string"); // No special chars in input

        // Test long unsafe char list
        string unsafeList = "!@#$%^&*()_+-=[]{}|;:',.<>?/`~\"\\";
        ASSERT_EQUAL(SReplaceAll("hello!world@test#", unsafeList, '_'), "hello_world_test_");

        // Test binary/high ASCII values
        string withBinary = "test\x01\x02\x03test";
        ASSERT_EQUAL(SReplaceAll(withBinary, "\x01\x02\x03", '_'), "test___test");
    }

    void testSReplaceAllBut()
    {
        // Test empty safe chars (all chars become unsafe)
        ASSERT_EQUAL(SReplaceAllBut("abc", "", '_'), "___");

        // Test all chars are safe
        ASSERT_EQUAL(SReplaceAllBut("abc", "abc", '_'), "abc");

        // Test alphanumeric safe chars
        ASSERT_EQUAL(SReplaceAllBut("hello123world!", "abcdefghijklmnopqrstuvwxyz0123456789", '_'),
                     "hello123world_");

        // Test keeping only letters
        ASSERT_EQUAL(SReplaceAllBut("a1b2c3", "abc", '_'), "a_b_c_");

        // Test with spaces as safe
        ASSERT_EQUAL(SReplaceAllBut("hello world!", " hellow", '_'), "hello wo_l__");

        // Test empty input
        ASSERT_EQUAL(SReplaceAllBut("", "abc", '_'), "");

        // Test single character
        ASSERT_EQUAL(SReplaceAllBut("a", "a", 'X'), "a");
        ASSERT_EQUAL(SReplaceAllBut("a", "b", 'X'), "X");

        // Test real-world use case: sanitizing filenames (keeping alphanumeric and basic punctuation)
        string filename = "My File (2024).txt";
        string sanitized = SReplaceAllBut(filename,
                                          "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.",
                                          '_');
        ASSERT_EQUAL(sanitized, "My_File__2024_.txt");
    }

    void SQResultTest()
    {
        TempDBFile dbFile;
        SQLite db(dbFile.filename, 1000, 1000, 1);
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        db.write("CREATE TABLE testTable(id INTEGER PRIMARY KEY, name STRING, value STRING, created DATE);");
        db.write("INSERT INTO testTable VALUES(1, 'name1', 'value1', '2023-12-20');");
        db.write("INSERT INTO testTable VALUES(2, 'name2', 'value2', '2023-12-21');");
        db.write("INSERT INTO testTable VALUES(3, 'name3', 'value3', '2023-12-22');");
        db.prepare();
        db.commit();

        db.beginTransaction(SQLite::TRANSACTION_TYPE::SHARED);
        SQResult result;
        db.read("SELECT name, value FROM testTable ORDER BY id;", result);
        db.rollback();

        // All our names make sense?
        ASSERT_EQUAL(result[0]["name"], "name1");
        ASSERT_EQUAL(result[1]["name"], "name2");
        ASSERT_EQUAL(result[2]["name"], "name3");

        // All our values make sense?
        ASSERT_EQUAL(result[0]["value"], "value1");
        ASSERT_EQUAL(result[1]["value"], "value2");
        ASSERT_EQUAL(result[2]["value"], "value3");

        // Validate our exception handling.
        ASSERT_ANY_THROW(result[0]["notacolumn"]);

        // Test aliased names.
        db.beginTransaction(SQLite::TRANSACTION_TYPE::SHARED);
        result.clear();
        db.read("SELECT name as coco, value FROM testTable ORDER BY id;", result);
        db.rollback();
        ASSERT_EQUAL(result[0]["coco"], "name1");
    }

    void testReturningClause()
    {
        // Given a sqlite DB with a table and pre inserted values
        TempDBFile dbFile;
        SQLite db(dbFile.filename, 1000, 1000, 1);
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        db.write("CREATE TABLE testReturning(id INTEGER PRIMARY KEY, name STRING, value STRING, created DATE);");
        db.write("INSERT INTO testReturning VALUES(11, 'name1', 'value1', '2024-12-02');");
        db.write("INSERT INTO testReturning VALUES(21, 'name2', 'value2', '2024-12-03');");
        db.prepare();
        db.commit();

        // When trying to delete a row by returning the deleted items
        db.beginTransaction(SQLite::TRANSACTION_TYPE::SHARED);
        SQResult result;
        db.writeIdempotent("DELETE FROM testReturning WHERE id = 21 AND name = 'name2' RETURNING id, name;", result);
        db.prepare();
        db.commit();

        // Verify that deleted items were returned as expected
        ASSERT_EQUAL("21", result[0][0]);
        ASSERT_EQUAL("name2", result[0][1]);

        // Verify that the row was successfully deleted and now the table has only one row
        db.beginTransaction(SQLite::TRANSACTION_TYPE::SHARED);
        db.read("SELECT name, value FROM testReturning ORDER BY id;", result);
        db.rollback();

        ASSERT_EQUAL(1, result.size());
        ASSERT_EQUAL(result[0]["name"], "name1");
        ASSERT_EQUAL(result[0]["value"], "value1");
    }

    void testSQueryBoundParameters()
    {
        TempDBFile dbFile;
        SQLite db(dbFile.filename, 1000, 1000, 1);

        // CREATE TABLE and INSERT one row with named bound parameters, including a BLOB containing embedded
        // null bytes (the case that motivated this work — string concatenation can't safely round-trip binary data).
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        db.write("CREATE TABLE params(i INTEGER, d REAL, t TEXT, b BLOB, n INTEGER);");

        string blobWithNulls("hello\0world\0\xff\xfe", 13);
        ASSERT_TRUE(db.write("INSERT INTO params VALUES (:i, :d, :t, :b, :n);", {
            {":i", SQLite::Parameter::i(42)},
            {":d", SQLite::Parameter::d(3.14)},
            {":t", SQLite::Parameter::text("hello")},
            {":b", SQLite::Parameter::blob(blobWithNulls)},
            {":n", SQLite::Parameter::null()},
        }));
        db.prepare();
        db.commit();

        // Read the row back via SQLite::read and verify every value round-tripped correctly.
        SQResult result;
        ASSERT_TRUE(db.read("SELECT i, d, t, b, n FROM params;", result));
        ASSERT_EQUAL((size_t) 1, result.size());
        ASSERT_EQUAL((size_t) 5, result[0].size());
        ASSERT_EQUAL("42", result[0]["i"]);
        ASSERT_EQUAL("3.14", result[0]["d"]);
        ASSERT_EQUAL("hello", result[0]["t"]);
        ASSERT_EQUAL(blobWithNulls, result[0]["b"]);
        // The NULL column returns an empty string via SQResult's string conversion.
        ASSERT_EQUAL("", result[0]["n"]);

        // Bound parameters can also be used with SELECT to filter. The `@` and `$` prefixes also work.
        ASSERT_TRUE(db.read("SELECT i FROM params WHERE i = @i AND t = $t;", {
            {"@i", SQLite::Parameter::i(42)},
            {"$t", SQLite::Parameter::text("hello")},
        }, result));
        ASSERT_EQUAL((size_t) 1, result.size());
        ASSERT_EQUAL("42", result[0][0]);

        // Querying for a value that doesn't match returns no rows.
        ASSERT_TRUE(db.read("SELECT i FROM params WHERE i = :target;",
                            {{":target", SQLite::Parameter::i(999)}}, result));
        ASSERT_EQUAL((size_t) 0, result.size());

        // The single-value read overload also takes bound parameters.
        ASSERT_EQUAL("hello", db.read("SELECT t FROM params WHERE i = :i;",
                                      {{":i", SQLite::Parameter::i(42)}}));

        // Empty params with a parameter-free statement still works (existing zero-arg behavior unchanged).
        ASSERT_TRUE(db.read("SELECT COUNT(*) FROM params;", result));
        ASSERT_EQUAL("1", result[0][0]);

        // Supplying a parameter name that isn't referenced by the SQL is allowed — extra entries are silently
        // skipped so callers can pass a superset map across multi-statement SQL where each statement only
        // references a subset of the placeholders.
        ASSERT_TRUE(db.read("SELECT 1;", {{":nope", SQLite::Parameter::i(0)}}, result));
        ASSERT_EQUAL("1", result[0][0]);
    }

    void testSQueryBoundParameterInjections()
    {
        TempDBFile dbFile;
        SQLite db(dbFile.filename, 1000, 1000, 1);

        // Seed a table with two rows so an "always true" injection would expose extra data if it succeeded.
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        db.write("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT, secret TEXT);");
        db.write("INSERT INTO users VALUES (1, 'alice', 'alice-secret');");
        db.write("INSERT INTO users VALUES (2, 'bob', 'bob-secret');");
        db.prepare();
        db.commit();

        SQResult result;

        // Classic tautology: as a bound parameter this must be matched as a literal string, not interpreted as SQL.
        // A successful injection would return both rows; a properly-bound value returns zero.
        ASSERT_TRUE(db.read("SELECT id, name FROM users WHERE name = :name;",
                            {{":name", SQLite::Parameter::text("alice' OR '1'='1")}}, result));
        ASSERT_EQUAL((size_t) 0, result.size());

        // Statement-terminator + piggybacked statement. SQLite's prepare() only compiles the first statement,
        // and bound text can't escape its quoting, so the trailing DROP must not execute.
        ASSERT_TRUE(db.read("SELECT id FROM users WHERE name = :name;",
                            {{":name", SQLite::Parameter::text("alice'; DROP TABLE users; --")}}, result));
        ASSERT_EQUAL((size_t) 0, result.size());
        // Verify the table still exists and is intact.
        ASSERT_TRUE(db.read("SELECT COUNT(*) FROM users;", result));
        ASSERT_EQUAL("2", result[0][0]);

        // Comment-out injection: the trailing `--` must be part of the literal, not SQL.
        ASSERT_TRUE(db.read("SELECT id FROM users WHERE name = :name AND secret = :secret;", {
            {":name", SQLite::Parameter::text("alice' --")},
            {":secret", SQLite::Parameter::text("wrong")},
        }, result));
        ASSERT_EQUAL((size_t) 0, result.size());

        // UNION SELECT injection: must be matched literally, not unioned in.
        ASSERT_TRUE(db.read("SELECT name FROM users WHERE name = :name;",
                            {{":name", SQLite::Parameter::text("x' UNION SELECT secret FROM users --")}}, result));
        ASSERT_EQUAL((size_t) 0, result.size());

        // Embedded NUL byte in a TEXT parameter: SQLite preserves the full byte sequence rather than truncating at NUL,
        // and it can't be used to terminate or hijack the SQL string.
        string nameWithNul("alice\0' OR '1'='1", 17);
        ASSERT_TRUE(db.read("SELECT id FROM users WHERE name = :name;",
                            {{":name", SQLite::Parameter::text(nameWithNul)}}, result));
        ASSERT_EQUAL((size_t) 0, result.size());

        // Numeric-context injection: passing a non-numeric string as an integer-typed parameter must not be reinterpreted
        // as SQL — Parameter::i takes an int64_t, so a malicious string literally can't be supplied through that path.
        // Confirm the integer comparison only matches the real row.
        ASSERT_TRUE(db.read("SELECT name FROM users WHERE id = :id;",
                            {{":id", SQLite::Parameter::i(1)}}, result));
        ASSERT_EQUAL((size_t) 1, result.size());
        ASSERT_EQUAL("alice", result[0][0]);

        // A legitimate value that happens to contain a single quote round-trips correctly when bound, proving the
        // protection isn't just "reject anything suspicious" — quotes inside data are preserved verbatim.
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        ASSERT_TRUE(db.write("INSERT INTO users VALUES (3, :name, 'x');",
                             {{":name", SQLite::Parameter::text("O'Brien")}}));
        db.prepare();
        db.commit();
        ASSERT_EQUAL("O'Brien", db.read("SELECT name FROM users WHERE id = :id;",
                                        {{":id", SQLite::Parameter::i(3)}}));
    }

    void testReadRejectsWrites()
    {
        TempDBFile dbFile;
        SQLite db(dbFile.filename, 1000, 1000, 1);
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        db.write("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);");
        db.write("INSERT INTO users VALUES (1, 'alice');");
        db.prepare();
        db.commit();

        // A write piggybacked on a read, as an injected value would do, fails without running.
        SQResult result;
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        ASSERT_FALSE(db.read("SELECT name FROM users; UPDATE users SET name = 'mallory'; --", result));
        ASSERT_FALSE(db.read("INSERT INTO users VALUES (2, 'mallory');", result));
        ASSERT_EQUAL(db.read("SELECT name FROM users;", nullptr), SQLITE_OK);
        ASSERT_NOT_EQUAL(db.read("DELETE FROM users;", nullptr), SQLITE_OK);
        ASSERT_TRUE(db.read("SELECT GROUP_CONCAT(name) FROM users;", result));
        ASSERT_EQUAL("alice", result[0][0]);
        db.rollback();

        // Transaction-control statements are reported as read-only by SQLite, but must not run from a read either:
        // a COMMIT here would commit the pending write without it ever being journaled.
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        ASSERT_TRUE(db.write("UPDATE users SET name = 'bob';"));
        ASSERT_FALSE(db.read("SELECT 1; COMMIT;", result));
        ASSERT_FALSE(db.read("SELECT 1; ROLLBACK;", result));
        ASSERT_FALSE(db.read("SAVEPOINT injected;", result));
        ASSERT_FALSE(db.read("RELEASE injected;", result));
        ASSERT_FALSE(db.read("BEGIN;", result));
        ASSERT_FALSE(db.read("ATTACH DATABASE ':memory:' AS injected;", result));
        ASSERT_FALSE(db.read("DETACH DATABASE main;", result));
        ASSERT_NOT_EQUAL(db.read("SELECT 1; COMMIT;", nullptr), SQLITE_OK);
        ASSERT_TRUE(db.insideTransaction());
        db.rollback();
        ASSERT_TRUE(db.read("SELECT GROUP_CONCAT(name) FROM users;", result));
        ASSERT_EQUAL("alice", result[0][0]);
    }

    void testInterruptedWriteAllowsNonDeterministicReads()
    {
        // Given a DB handle whose write was interrupted by a timeout
        TempDBFile dbFile;
        SQLite db(dbFile.filename, 1000, 1000, 1);
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        db.write("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);");
        db.prepare();
        db.commit();
        db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
        db.setTimeout(1);
        usleep(1000);
        ASSERT_THROW(db.write("INSERT INTO users VALUES (1, 'alice');"), SQLite::timeout_error);
        db.clearTimeout();
        db.rollback();

        // When a later transaction on the same handle reads with a non-deterministic function
        SQResult result;
        db.beginTransaction(SQLite::TRANSACTION_TYPE::SHARED);
        bool readSucceeded = db.read("SELECT CURRENT_TIMESTAMP;", result);
        db.rollback();

        // Then the read is allowed, since it is not a write
        ASSERT_TRUE(readSucceeded);
    }

    void testOpenWaitsForDatabaseLock()
    {
        // Given an existing WAL2 database
        TempDBFile dbFile;
        {
            SQLite db(dbFile.filename, 1000, 1000, 1);
            db.beginTransaction(SQLite::TRANSACTION_TYPE::EXCLUSIVE);
            db.write("CREATE TABLE testTable(id INTEGER PRIMARY KEY, value TEXT);");
            db.write("INSERT INTO testTable VALUES(1, 'value1');");
            db.prepare();
            db.commit();
        }

        // And a connection that holds an exclusive lock on it, like a previous process does while its last connection
        // checkpoints the WAL on close
        sqlite3* lockingDB = nullptr;
        ASSERT_EQUAL(sqlite3_open_v2(dbFile.filename, &lockingDB, SQLITE_OPEN_READWRITE, nullptr), SQLITE_OK);
        ASSERT_EQUAL(sqlite3_exec(lockingDB, "PRAGMA locking_mode = EXCLUSIVE; SELECT COUNT(*) FROM testTable;", nullptr, nullptr, nullptr), SQLITE_OK);

        // When a new handle opens the database while the lock is held for longer than a single query retries on its own
        const auto start = chrono::steady_clock::now();
        auto [releaseThread, releaseResult] = SThread([lockingDB]() {
            this_thread::sleep_for(chrono::seconds(3));
            sqlite3_close_v2(lockingDB);
        });
        SQLite db(dbFile.filename, 1000, 1000, 1);
        const int64_t elapsedMS = chrono::duration_cast<chrono::milliseconds>(chrono::steady_clock::now() - start).count();
        releaseThread.join();
        releaseResult.get();

        // Then the handle waits for the lock instead of aborting, and reads the existing data
        ASSERT_GREATER_THAN_EQUAL(elapsedMS, 3000);
        ASSERT_EQUAL(db.read("SELECT value FROM testTable WHERE id = 1;"), "value1");
    }

    void testTerminationWhileWaitingForDatabaseLockExitsCleanly()
    {
        // Given a server whose WAL2 database, which doesn't have the server's journal tables yet, another connection holds
        // an exclusive lock on
        BedrockTester tester({}, {}, 0, 0, 0, false);
        const string filename = tester.getArg("-db");
        sqlite3* setupDB = nullptr;
        ASSERT_EQUAL(sqlite3_open_v2(filename.c_str(), &setupDB, SQLITE_OPEN_READWRITE, nullptr), SQLITE_OK);
        ASSERT_EQUAL(sqlite3_exec(setupDB, "PRAGMA journal_mode = WAL2; CREATE TABLE test(id INTEGER PRIMARY KEY);", nullptr, nullptr, nullptr), SQLITE_OK);
        sqlite3_close_v2(setupDB);
        sqlite3* lockingDB = nullptr;
        ASSERT_EQUAL(sqlite3_open_v2(filename.c_str(), &lockingDB, SQLITE_OPEN_READWRITE, nullptr), SQLITE_OK);
        ASSERT_EQUAL(sqlite3_exec(lockingDB, "PRAGMA locking_mode = EXCLUSIVE; SELECT COUNT(*) FROM sqlite_master;", nullptr, nullptr, nullptr), SQLITE_OK);

        // And the server is still retrying its first read two seconds after its control port answers. A server that
        // opened the database would have created its sync node by then, so a Status with no sync node shows it's still
        // waiting for the lock.
        ASSERT_FALSE(tester.startServer(false).empty());
        this_thread::sleep_for(chrono::seconds(2));
        int status = 0;
        ASSERT_EQUAL(waitpid(tester.getPID(), &status, WNOHANG), 0);
        ASSERT_TRUE(tester.waitForStatusTerm("syncNodeAvailable", "false", 1'000'000));

        // When it receives SIGTERM, and the lock clears before its next read
        kill(tester.getPID(), SIGTERM);
        sqlite3_close_v2(lockingDB);
        const bool didExit = tester.waitForExit(status, 30'000'000);

        // Then it exits normally instead of aborting, without starting up, which would have created its journal tables
        ASSERT_TRUE(didExit);
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQUAL(WEXITSTATUS(status), 0);
        sqlite3* checkDB = nullptr;
        ASSERT_EQUAL(sqlite3_open_v2(filename.c_str(), &checkDB, SQLITE_OPEN_READWRITE, nullptr), SQLITE_OK);
        SQResult journalTables;
        ASSERT_EQUAL(SQuery(checkDB, "SELECT name FROM sqlite_master WHERE name = 'journal';", journalTables), SQLITE_OK);
        sqlite3_close_v2(checkDB);
        ASSERT_TRUE(journalTables.empty());
    }

    void SRedactSensitiveValuesTest()
    {
        string logValue = R"({"edits":["test1", "test2", "test3"]})";
        SRedactSensitiveValues(logValue);
        ASSERT_EQUAL(R"({"edits":["REDACTED"]})", logValue);

        logValue = R"({"authToken":"123IMANAUTHTOKEN321"})";
        SRedactSensitiveValues(logValue);
        ASSERT_EQUAL(R"({"authToken":<REDACTED>)", logValue);

        logValue = R"({"exitTo":"inbox?policyID=1&authToken=123IMANAUTHTOKEN321&email=a%40b.com"})";
        SRedactSensitiveValues(logValue);
        ASSERT_EQUAL(R"({"exitTo":"inbox?policyID=1&authToken=<REDACTED>&email=a%40b.com"})", logValue);

        logValue = "UPDATE nameValuePairs SET value='{\"exitTo\":\"inbox?authToken=123IMANAUTH";
        SRedactSensitiveValues(logValue);
        ASSERT_EQUAL("UPDATE nameValuePairs SET value='{\"exitTo\":\"inbox?authToken=<REDACTED>", logValue);

        logValue = R"({"html":"private conversation happens here"})";
        SRedactSensitiveValues(logValue);
        ASSERT_EQUAL(R"({"html":"<REDACTED>"})", logValue);
    }

    void SComposeHTTPTest()
    {
        string methodLine = "500 Internal Server Error";
        string buffer = SComposeHTTP(methodLine, {}, "");
        ASSERT_EQUAL(buffer, "500 Internal Server Error\r\nContent-Length: 0\r\n\r\n");

        // Verify that a methodLine with control characters in it is encoded, so it can't inject a header
        string methodLineWithControlChars = "500 Internal Server Error\r\nContent-Type: application/json";
        buffer = SComposeHTTP(methodLineWithControlChars, {}, "");
        ASSERT_EQUAL(buffer, "500 Internal Server Error%0D%0AContent-Type%3A application%2Fjson\r\nContent-Length: 0\r\n\r\n");

        // The requestID is first on the wire even when other headers sort before it.
        for (const string requestIDHeader : {"requestID", "ReQuEsTiD"}) {
            SData request("CreateJob");
            request["data"] = "{}";
            request["name"] = "www-prod/Test";
            request[requestIDHeader] = "webrock-request-id";
            request.content = "body";
            const string expectedRequest = "CreateJob\r\n" + requestIDHeader + ": webrock-request-id\r\n"
                "data: {}\r\nname: www-prod/Test\r\nContent-Length: 4\r\n\r\nbody";
            ASSERT_EQUAL(request.serialize(), expectedRequest);

            ostringstream out;
            request.serialize(out);
            ASSERT_EQUAL(out.str(), expectedRequest);
        }
    }

    void testEncodeDecodeURIComponent()
    {
        // ASCII passthrough
        ASSERT_EQUAL(SEncodeURIComponent("hello"), "hello");
        ASSERT_EQUAL(SDecodeURIComponent(SEncodeURIComponent("hello")), "hello");

        // Space → +
        ASSERT_EQUAL(SEncodeURIComponent("hello world"), "hello+world");
        ASSERT_EQUAL(SDecodeURIComponent(SEncodeURIComponent("hello world")), "hello world");

        // UTF-8: ā (U+0101) = bytes 0xC4 0x81 → %C4%81
        ASSERT_EQUAL(SEncodeURIComponent("Sh\xC4\x81hrukh"), "Sh%C4%81hrukh");
        ASSERT_EQUAL(SDecodeURIComponent(SEncodeURIComponent("Sh\xC4\x81hrukh")), "Sh\xC4\x81hrukh");

        // UTF-8: ü (U+00FC) = bytes 0xC3 0xBC → %C3%BC
        ASSERT_EQUAL(SEncodeURIComponent("\xC3\xBC"), "%C3%BC");
        ASSERT_EQUAL(SDecodeURIComponent(SEncodeURIComponent("\xC3\xBC")), "\xC3\xBC");
    }

    void testResolveHost()
    {
        // A raw IP needs no lookup at all.
        sockaddr_in addr;
        ASSERT_TRUE(SResolveHost("127.0.0.1:443", addr));
        ASSERT_EQUAL(addr.sin_family, AF_INET);
        ASSERT_EQUAL(ntohs(addr.sin_port), 443);
        ASSERT_EQUAL(addr.sin_addr.s_addr, inet_addr("127.0.0.1"));

        // A name goes through getaddrinfo. `localhost` comes out of /etc/hosts, so this doesn't
        // depend on the network.
        sockaddr_in resolved;
        ASSERT_TRUE(SResolveHost("localhost:443", resolved));
        ASSERT_EQUAL(ntohs(resolved.sin_port), 443);

        // The port comes from the host string, not from whatever the resolver says.
        sockaddr_in otherPort;
        ASSERT_TRUE(SResolveHost("localhost:80", otherPort));
        ASSERT_EQUAL(ntohs(otherPort.sin_port), 80);
        ASSERT_EQUAL(otherPort.sin_addr.s_addr, resolved.sin_addr.s_addr);

        // A name that doesn't resolve fails, and so does one we can't parse.
        ASSERT_FALSE(SResolveHost("nonexistent-probe-xyzzy.invalid:443", addr));
        ASSERT_FALSE(SResolveHost("", addr));
    }

    void testSGetPeerNamePreservesErrno()
    {
        // Callers pass SGetPeerName(s) and errno as sibling arguments while reporting a failure from send() or
        // recv(). Argument evaluation order is unspecified, so if getpeername() were allowed to overwrite errno the
        // caller could report ENOTCONN instead of the real error and treat a recoverable failure as fatal.
        int s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        ASSERT_TRUE(s >= 0);

        // An unconnected socket makes getpeername() fail, which is the case that sets errno.
        errno = EAGAIN;
        const string peerName = SGetPeerName(s);
        ASSERT_EQUAL(errno, EAGAIN);

        // The failing errno still reaches the description.
        ASSERT_EQUAL(peerName, "(errno#" + SToStr(ENOTCONN) + ")");

        close(s);
    }
} __LibStuff;
