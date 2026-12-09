"""
Selenium Webpage HTML Scraper

Currently designed around Firefox, but can also work with Chrome; results may vary
"""
from urllib.parse import urlparse
import datetime
import random
from ural import is_url

from extensions.web_studies.selenium_scraper import SeleniumSearch
from common.lib.exceptions import ProcessorInterruptedException
from common.lib.item_mapping import MappedItem
from common.lib.user_input import UserInput
from common.lib.helpers import readable_url, url_to_hash

class SearchWithSelenium(SeleniumSearch):
    """
    Get HTML via the Selenium webdriver and Firefox browser
    """
    type = "url_scraper-search"  # job ID
    category = "Search"  # category
    title = "Selenium Url Collector"  # title displayed in UI
    description = "Query a list of urls to scrape HTML source code"  # description displayed in UI
    extension = "ndjson"

    @classmethod
    def get_options(cls, parent_dataset=None, config=None):
        options = {
            "intro-1": {
                "type": UserInput.OPTION_INFO,
                "help": "Collect text and HTML from a provided list of URLs/links using a Firefox browser."
                        "This uses [Selenium](https://selenium-python.readthedocs.io/) in combination with "
                        "a [Firefox webdriver](https://github.com/mozilla/geckodriver/releases)."
                        "\n"
                        "Using a browser more closely mimics a person compared with simple HTML requests. It "
                        "will also render JavaScript that starts as soon as a url is retrieved by a browser. "
            },
            "query-info": {
                "type": UserInput.OPTION_INFO,
                "help": "Please enter a list of urls one per line. Include the protocol (e.g., http://, https://)."
            },
            "query": {
                "type": UserInput.OPTION_TEXT_LARGE,
                "help": "List of urls"
            },
            "advanced-options-toggle": {
                "type": UserInput.OPTION_CHOICE,
                "help": "Show advanced options",
                "options": {
                    "false": "No",
                    "true": "Yes"
                },
                "default": "false"
            },
            "intro-cookies": {
                "type": UserInput.OPTION_INFO,
                "help": "The following options can be used to add user cookies to the browser. This can be useful for sites that require a login or that show cookie "
                        "walls before allowing access to the site content. These options may not work for all sites and may lead to unexpected results, such as "
                        "missing screenshots or incomplete page loads. *This may also result in blocked access to some sites or even banning*. You can use tools such as "
                        "[Cookie-Editor](https://addons.mozilla.org/en-US/firefox/addon/cookie-editor/) to copy your brower's cookies.",
                "requires": "advanced-options-toggle==true"
            },
            "cookies-toggle": {
                "type": UserInput.OPTION_CHOICE,
                "help": "Upload cookies format",
                "options": {
                    "none": "Don't add user cookies",
                    "json": "Add user cookies in JSON format",
                    },
                "default": "none",
                "requires": "advanced-options-toggle==true"
            },
            "add_user_cookies_json": {
                "type": UserInput.OPTION_TEXT_JSON,
                "help": "Cookies in JSON format",
                "default": [],
                "tooltip": 'e.g. [{"name": "cookie1", "value": "value1", "domain": ".example.com"}, {"name": "cookie2", "value": "value2", "domain": ".example.com"}]',
                "requires": ["advanced-options-toggle==true", "cookies-toggle==json"],
                "sensitive": True,
            },

        }
        if config.get("selenium.display_advanced_options", default=False):
            options["subpages"] = {
                "type": UserInput.OPTION_TEXT,
                "help": "Crawl additional links/subpages",
                "min": 0,
                "max": 5,
                "default": 0,
                "tooltip": "If enabled, the scraper will also crawl and collect random links found on the provided page."
            }
            options["anti_detection"] = {
                "type": UserInput.OPTION_TOGGLE,
                "default": False,
                "help": "Attempt to avoid bot detection",
                "tooltip": "Applies best-effort measures to make the browser look less automated. "
                           "Effectiveness is not guaranteed and varies per site; which measures were "
                           "applied is recorded in the log.",
            }

        return options

    def get_items(self, query):
        """
        Separate and check urls, then loop through each and collects the HTML.

        :param query:
        :return:
        """
        scrape_additional_subpages = self.parameters.get("subpages", 0)
        urls_to_scrape = [{'url':url, 'base_url':url, 'num_additional_subpages': scrape_additional_subpages, 'subpage_links':[]} for url in query.get('urls')]

        # Cookies
        user_cookies = self.parameters.get("add_user_cookies_json", []) if self.parameters.get("cookies-toggle") == "json" else []

        # Do not scrape the same site twice
        scraped_urls = set()
        num_urls = len(urls_to_scrape)
        if scrape_additional_subpages:
            num_urls = num_urls * (scrape_additional_subpages + 1)

        done = 0
        count = 0
        unable_to_scrape = []
        while urls_to_scrape:
            count += 1
            if self.interrupted:
                raise ProcessorInterruptedException("Interrupted while scraping urls from the Web Archive")

            self.dataset.update_progress(done / num_urls)
            self.dataset.update_status("Captured %i of %i possible URLs" % (done, num_urls))

            # Grab first url
            url_obj = urls_to_scrape.pop(0)
            url = url_obj['url']
            num_additional_subpages = url_obj['num_additional_subpages']
            result = {
                "id": url_to_hash(url),
                "base_url": url_obj['base_url'],
                "url": url,
                "final_url": None,
                "subject": None,
                "body": None,
                "html": None,
                "detected_404": None,
                "timestamp": None,
                "error": '',
                "embedded_iframes": [],
            }

            attempts = 0
            success = False
            scraped_page = {}
            while attempts < 2:
                attempts += 1
                try:
                    scraped_page = self.simple_scrape_page(url, extract_links=True, user_cookies=user_cookies)
                except Exception as e:
                    self.dataset.log('Url %s unable to be scraped with error: %s' % (url, str(e)))
                    self.restart_selenium()
                    result['error'] = 'SCRAPE ERROR:\n' + str(e) + '\n'
                    continue

                # Check for results and collect text
                if scraped_page:
                    scraped_page['text'] = self.scrape_beautiful_text(scraped_page['page_source'])
                else:
                    # Hard Fail?
                    self.dataset.log('Hard fail; no page source on url: %s' % url)
                    continue

                # Check for 404 errors
                if scraped_page['detected_404']:
                    four_oh_four_error = '404 detected on url: %s' % url
                    scraped_page['error'] = four_oh_four_error if not scraped_page.get('error', False) else scraped_page['error'] + four_oh_four_error
                    break
                else:
                    success = True
                    scraped_urls.add(url)
                    break

            if success:
                self.dataset.log('Collected: %s' % url)
                done += 1
                # Update result and yield it
                result['final_url'] = scraped_page.get('final_url')
                result['body'] = scraped_page.get('text')
                result['subject'] = scraped_page.get('page_title')
                result['html'] = scraped_page.get('page_source')
                result['detected_404'] = scraped_page.get('detected_404')
                result['timestamp'] = int(datetime.datetime.now().timestamp())
                result['error'] = scraped_page.get('error') # This should be None...
                result['selenium_links'] = scraped_page.get('links', [])

                # Collect links from page source; resolve against where the page ended up, not where we asked
                num_of_links, links = self.get_beautiful_links(scraped_page['page_source'],
                                                               scraped_page.get('final_url') or url)
                result['scraped_links'] = links

                # Scrape iframes as well
                # These could be visible on the page, but are not in the page source
                # TODO: Selenium can select iframes and pull the source that way; this may be better than the below method
                iframe_links = self.get_beautiful_iframe_links(scraped_page['page_source'])
                while iframe_links:
                    link = iframe_links.pop(0)
                    if not link:
                        # Unable to extract link to iframe source
                        continue
                    if not is_url(link):
                        self.dataset.log(f"Skipping iframe page source found on {scraped_page.get('final_url')} due to malformed URL: {link}")
                        continue

                    result['embedded_iframes'].append(link)
                    try:
                        iframe_page = self.simple_scrape_page(link, extract_links=True, user_cookies=user_cookies)
                    except Exception as e:
                        self.dataset.log(f"Unable to collect iframe page source found on {scraped_page.get('final_url')}: {link} with error: {str(e)}")
                        continue

                    if iframe_page:
                        result['body'] += ['\n'] + self.scrape_beautiful_text(iframe_page['page_source'])
                        result['html'] += '\n' + iframe_page['page_source']
                        result['selenium_links'] += iframe_page.get('links', [])
                        # Collect links from page source; the iframe resolves against its own URL
                        num_of_links, links = self.get_beautiful_links(iframe_page['page_source'],
                                                                       iframe_page.get('final_url') or link)
                        result['scraped_links'] += links

                # Check if additional subpages need to be crawled
                if num_additional_subpages > 0:
                    # Check if any link from base_url are available
                    if not url_obj['subpage_links']:
                        # If not, use this pages links collected above
                        # Format selenium_links to match scraped_links for deduping
                        selenium_links = [{'url': link} for link in result['selenium_links']]
                        # Combine and dedup selenium and beautifulsoup links
                        combined_links = {link['url']: link for link in (selenium_links + result['scraped_links'])}.values()

                        # Randomize links (else we end up with mostly menu items at the top of webpages)
                        random.shuffle(list(combined_links))
                        links = list(combined_links)
                    else:
                        links = url_obj['subpage_links']

                    # Find the first link that has not been previously scraped
                    while links:
                        link = links.pop(0)
                        if self.check_exclude_link(link.get('url'), scraped_urls, base_url='.'.join(urlparse(url_obj['base_url']).netloc.split('.')[1:])):
                            # Add it to be scraped next
                            urls_to_scrape.insert(0, {
                                'url': link.get('url'),
                                'base_url': url_obj['base_url'],
                                'num_additional_subpages': num_additional_subpages - 1, # Make sure to request less additional pages
                                'subpage_links':links,
                            })
                            break

                yield result

            else:
                # Page was not successfully scraped
                # Still need subpages?
                if num_additional_subpages > 0:
                    # Add the next one if it exists
                    links = url_obj['subpage_links']
                    while links:
                        link = links.pop(0)
                        if self.check_exclude_link(link.get('url'), scraped_urls, base_url='.'.join(urlparse(url_obj['base_url']).netloc.split('.')[1:])):
                            # Add it to be scraped next
                            urls_to_scrape.insert(0, {
                                'url': link.get('url'),
                                'base_url': url_obj['base_url'],
                                'num_additional_subpages': num_additional_subpages - 1, # Make sure to request less additional pages
                                'subpage_links':links,
                            })
                            break
                # Unsure if we should return ALL failures, but certainly the originally supplied urls
                result['timestamp'] = int(datetime.datetime.now().timestamp())
                if scraped_page:
                    result['error'] = scraped_page.get('error')
                else:
                    # missing error...
                    result['error'] = 'Unable to scrape'
                unable_to_scrape.append(f"Unable to scrape url {url}: {result['error']}")

                yield result

        if unable_to_scrape:
            self.dataset.log("Unable to scrape the following urls:")
            for error in unable_to_scrape:
                self.dataset.log(error)
        self.dataset.update_status(f"Collected {done} of {num_urls} possible URLs." + (f"; Unable to scrape {len(unable_to_scrape)} urls. See log for details." if unable_to_scrape else ''), is_final=True)

    @staticmethod
    def map_item(page_result):
        """
        Map webpage result from JSON to 4CAT expected values.

        This makes some minor changes to ensure processors can handle specific
        columns and "export to csv" has formatted data.

        :param json page_result:  Object with original datatypes
        :return dict:  Dictionary in the format expected by 4CAT
        """
        if not page_result.get("id"):
            page_result["id"] = url_to_hash(page_result.get("url"))
        # URLs are stored percent-encoded (validate_query puts user input through requote_uri), which makes
        # non-ASCII ones unreadable. readable_url() shows those characters as themselves without changing where the
        # URL leads, so a re-fetch downstream is unaffected.
        for field in ("base_url", "url", "final_url"):
            if page_result.get(field):
                page_result[field] = readable_url(page_result[field])

        # Convert list of text strings to one string
        page_result['body'] = '\n'.join(page_result.get('body')) if page_result.get('body') else ''
        # Convert list of link objects to comma seperated urls
        page_result['scraped_links'] = ','.join(readable_url(link.get('url')) for link in page_result.get('scraped_links')) if isinstance(page_result.get('scraped_links'), list) else page_result.get('scraped_links', '')
        # Convert list of links to comma seperated urls
        page_result['selenium_links'] = ','.join(readable_url(link) for link in page_result.get('selenium_links')) if isinstance(page_result.get('selenium_links'), list) else page_result.get('selenium_links', '')

        return MappedItem(page_result)


    @staticmethod
    def validate_query(query, request, config):
        """
        Validate input for a dataset query on the Selenium Webpage Scraper.

        Will raise a QueryParametersException if invalid parameters are
        encountered. Parameters are additionally sanitised.

        :param dict query:  Query parameters, from client-side.
        :param request:  Flask request
        :param User user:  User object of user who has submitted the query
        :return dict:  Safe query parameters
        """
        validated_urls = SeleniumSearch.urls_from_query(query)

        return {
            "urls": validated_urls,
            "subpages": query.get("subpages", 0),
            "cookies-toggle": query.get("cookies-toggle", "none"),
            "add_user_cookies_json": query.get("add_user_cookies_json", []) if query.get("cookies-toggle") == "json" else []
            }
